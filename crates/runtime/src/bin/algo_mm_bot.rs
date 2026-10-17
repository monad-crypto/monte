use algo_mm_config::RuntimeConfig;
use algo_mm_core::{ActionLifecycleTimestamps, ClientOrderId, InstrumentId, VenueOrderId};
use algo_mm_engine::{
    BookSnapshot, ClockTick, EventLoopClockConfig, EventLoopHandler, MarketDataPacket,
    VenueEventLoop,
};
use algo_mm_execution::{
    BatchSendError, CANCEL_BATCH_ROLLBACK_REASON, CancelOrderRequest, ExecutionError,
    ExecutionVenue, ModifyOrderRequest, OrderEvent, OrderManager, OrderRequest, SubmitOrderRequest,
    TimedActionLifecycle, TimedOrderEvent,
};
use algo_mm_market_data::live_consume::{
    EnvelopeMeta, NatsClient, market_data_subject_for_instrument, parse_market_data_envelope,
};
use algo_mm_market_data::live_publish::nats_addr_from_url;
use algo_mm_post_trade::{ActionRecord, ActionType};
use algo_mm_runtime::{
    RuntimeBuildError, RuntimePostTradeSink, build_guarded_kuru_runner_with_prod_strategy_id,
    build_kuru_market, build_strategy_engine_with_prod_strategy_id, open_post_trade_sink,
    process_kuru_market_data_order_fills,
};
use algo_mm_strategy::{
    StrategyEngine, StrategyEngineCycle, StrategyEngineOrderEventCycle, StrategyMetrics,
    StrategyMode, StrategyRunner, StrategyRunnerError,
};
use algo_mm_valuation::SignalRegistry;
use algo_mm_venues::kuru::{
    GuardedKuruExecutionClient, KuruAsyncExecutionClient, KuruCancelOrderRequest, KuruClientError,
    KuruExecutionClient, KuruExecutionVenue, KuruIocOrderRequest, KuruLimitOrderRequest,
    KuruModifyOrderRequest, KuruOrderEvent, KuruRpcTransactionClient,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::env;
use std::ffi::c_void;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[path = "algo_mm_bot/strategy_control.rs"]
mod strategy_control;

const SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(250);
const STRATEGY_STATUS_INTERVAL: Duration = Duration::from_millis(250);
const LIVE_NATS_POLL_TIMEOUT: Duration = Duration::from_millis(100);
const SIGINT: i32 = 2;
const SIGTERM: i32 = 15;

static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);

unsafe extern "C" {
    fn signal(signum: i32, handler: extern "C" fn(i32)) -> *mut c_void;
}

extern "C" fn handle_shutdown_signal(_signal: i32) {
    SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
}

fn install_shutdown_signal_handlers() {
    SHUTDOWN_REQUESTED.store(false, Ordering::SeqCst);
    unsafe {
        signal(SIGINT, handle_shutdown_signal);
        signal(SIGTERM, handle_shutdown_signal);
    }
}

fn shutdown_requested() -> bool {
    SHUTDOWN_REQUESTED.load(Ordering::SeqCst)
}

fn main() -> ExitCode {
    match run(env::args().skip(1)) {
        Ok(message) => {
            println!("{message}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: impl IntoIterator<Item = String>) -> Result<String, CliError> {
    let args = CliArgs::parse(args)?;
    if let Some(path) = &args.secrets_env_path {
        load_secrets_env(path)?;
    }
    let config = read_config(&args.config_path, &args.strategy_path)?;

    match args.mode {
        CliMode::ValidateOnly => Ok(format!(
            "valid runtime config: {}",
            args.config_path.to_string_lossy()
        )),
        CliMode::DryRun => {
            let sink = open_post_trade_sink(&config)?;
            let _runner = build_guarded_kuru_runner_with_prod_strategy_id(
                &config,
                NoopKuruClient,
                sink,
                &SignalRegistry::with_builtins(),
                args.prod_strategy_id,
            )?;
            Ok(format!(
                "dry-run runtime assembled: {}",
                args.config_path.to_string_lossy()
            ))
        }
        CliMode::ShadowLive(settings) => {
            run_shadow_live(&config, &args.config_path, args.prod_strategy_id, settings)
        }
        CliMode::KuruLive(settings) => {
            run_kuru_live(&config, &args.config_path, args.prod_strategy_id, settings)
        }
    }
}

fn load_secrets_env(path: &PathBuf) -> Result<(), CliError> {
    dotenvy::from_path_override(path)?;
    Ok(())
}

fn read_config(path: &PathBuf, strategy_path: &PathBuf) -> Result<RuntimeConfig, CliError> {
    let input = fs::read_to_string(path)?;
    let input = inject_runtime_strategy(&input, strategy_path)?;
    Ok(RuntimeConfig::from_json(&input)?)
}

fn inject_runtime_strategy(input: &str, strategy_path: &PathBuf) -> Result<String, CliError> {
    let mut value =
        serde_json::from_str::<Value>(input).map_err(algo_mm_config::ConfigError::from)?;
    let Some(object) = value.as_object_mut() else {
        return Ok(input.to_owned());
    };
    if object.contains_key("strategy") {
        return Err(CliError::Usage(
            "runtime config files must not embed strategy; pass the strategy JSON with --strategy"
                .to_owned(),
        ));
    }
    if object.contains_key("strategy_path") {
        return Err(CliError::Usage(
            "runtime config files must not contain strategy_path; pass the strategy JSON with --strategy"
                .to_owned(),
        ));
    }
    let strategy_input = fs::read_to_string(strategy_path)?;
    let strategy = serde_json::from_str::<Value>(&strategy_input)
        .map_err(algo_mm_config::ConfigError::from)?;
    object.insert("strategy".to_owned(), strategy);
    serde_json::to_string(&value)
        .map_err(algo_mm_config::ConfigError::from)
        .map_err(Into::into)
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CliArgs {
    config_path: PathBuf,
    strategy_path: PathBuf,
    secrets_env_path: Option<PathBuf>,
    mode: CliMode,
    prod_strategy_id: u64,
}

impl CliArgs {
    fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, CliError> {
        let mut config_path = None;
        let mut strategy_path = None;
        let mut secrets_env_path = None;
        let mut mode = None;
        let mut prod_strategy_id = 0;
        let mut nats_label = env::var("NATS_URL")
            .or_else(|_| env::var("NATS_ADDR"))
            .unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned());
        let mut subjects = Vec::new();
        let mut max_messages = None;
        let mut status_every_messages = 1_000;
        let mut strategy_status_subject = None;
        let mut strategy_control_subject = None;
        let mut strategy_log_dir = None;
        let mut initial_strategy_mode = Some(StrategyMode::Stopped);
        let mut args = args.into_iter();

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--config" => {
                    let Some(path) = args.next() else {
                        return Err(CliError::Usage("--config requires a path".to_owned()));
                    };
                    config_path = Some(PathBuf::from(path));
                }
                "--strategy" | "--strategy-json" => {
                    strategy_path = Some(PathBuf::from(next_cli_value(&mut args, arg.as_str())?));
                }
                "--secrets-env" | "--env-file" => {
                    let Some(path) = args.next() else {
                        return Err(CliError::Usage(format!("{arg} requires a path")));
                    };
                    secrets_env_path = Some(PathBuf::from(path));
                }
                "--prod-strategy-id" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--prod-strategy-id requires an unsigned integer".to_owned(),
                        ));
                    };
                    prod_strategy_id = value.parse::<u64>().map_err(|_| {
                        CliError::Usage(
                            "--prod-strategy-id requires an unsigned integer".to_owned(),
                        )
                    })?;
                }
                "--nats-url" | "--nats-addr" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(format!(
                            "{arg} requires a URL or host:port"
                        )));
                    };
                    nats_label = value;
                }
                "--subject" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage("--subject requires a subject".to_owned()));
                    };
                    subjects.push(value);
                }
                "--clear-subjects" => subjects.clear(),
                "--max-messages" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--max-messages requires an unsigned integer".to_owned(),
                        ));
                    };
                    max_messages = Some(value.parse::<u64>().map_err(|_| {
                        CliError::Usage("--max-messages requires an unsigned integer".to_owned())
                    })?);
                }
                "--status-every-messages" => {
                    let Some(value) = args.next() else {
                        return Err(CliError::Usage(
                            "--status-every-messages requires an unsigned integer".to_owned(),
                        ));
                    };
                    status_every_messages = value.parse::<u64>().map_err(|_| {
                        CliError::Usage(
                            "--status-every-messages requires an unsigned integer".to_owned(),
                        )
                    })?;
                }
                "--strategy-status-subject" => {
                    strategy_status_subject =
                        Some(next_cli_value(&mut args, "--strategy-status-subject")?);
                }
                "--strategy-control-subject" => {
                    strategy_control_subject =
                        Some(next_cli_value(&mut args, "--strategy-control-subject")?);
                }
                "--strategy-log-dir" => {
                    strategy_log_dir = Some(PathBuf::from(next_cli_value(
                        &mut args,
                        "--strategy-log-dir",
                    )?));
                }
                "--start-running" => {
                    initial_strategy_mode = Some(StrategyMode::Normal);
                }
                "--initial-strategy-mode" => {
                    let value = next_cli_value(&mut args, "--initial-strategy-mode")?;
                    initial_strategy_mode = Some(parse_initial_strategy_mode(&value)?);
                }
                "--validate-only" => set_mode(&mut mode, CliMode::ValidateOnly)?,
                "--dry-run" => set_mode(&mut mode, CliMode::DryRun)?,
                "--shadow-live" => set_mode(
                    &mut mode,
                    CliMode::ShadowLive(ShadowLiveSettings::default()),
                )?,
                "--kuru-live" => {
                    set_mode(&mut mode, CliMode::KuruLive(ShadowLiveSettings::default()))?
                }
                "--help" | "-h" => return Err(CliError::Usage(usage().to_owned())),
                unknown => {
                    return Err(CliError::Usage(format!(
                        "unknown argument {unknown}\n{}",
                        usage()
                    )));
                }
            }
        }

        if matches!(mode, Some(CliMode::ShadowLive(_) | CliMode::KuruLive(_))) {
            let nats_addr = nats_addr_from_url(&nats_label).map_err(|error| {
                CliError::Usage(format!("invalid NATS address {nats_label}: {error}"))
            })?;
            let settings = ShadowLiveSettings {
                nats_label,
                nats_addr,
                subjects,
                max_messages,
                status_every_messages,
                strategy_status_subject,
                strategy_control_subject,
                strategy_log_dir,
                initial_strategy_mode,
            };
            mode = Some(match mode {
                Some(CliMode::ShadowLive(_)) => CliMode::ShadowLive(settings),
                Some(CliMode::KuruLive(_)) => CliMode::KuruLive(settings),
                other => other.expect("live mode checked above"),
            });
        }

        Ok(Self {
            config_path: config_path
                .ok_or_else(|| CliError::Usage(format!("missing --config <PATH>\n{}", usage())))?,
            strategy_path: strategy_path.ok_or_else(|| {
                CliError::Usage(format!("missing --strategy <PATH>\n{}", usage()))
            })?,
            secrets_env_path,
            mode: mode.ok_or_else(|| {
                CliError::Usage(format!(
                    "choose exactly one mode: --validate-only, --dry-run, --shadow-live, or --kuru-live\n{}",
                    usage()
                ))
            })?,
            prod_strategy_id,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CliMode {
    ValidateOnly,
    DryRun,
    ShadowLive(ShadowLiveSettings),
    KuruLive(ShadowLiveSettings),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct ShadowLiveSettings {
    nats_label: String,
    nats_addr: String,
    subjects: Vec<String>,
    max_messages: Option<u64>,
    status_every_messages: u64,
    strategy_status_subject: Option<String>,
    strategy_control_subject: Option<String>,
    /// `--strategy-log-dir` as given: unset means the default beside the
    /// post-trade output, `none` means no file.
    strategy_log_dir: Option<PathBuf>,
    initial_strategy_mode: Option<StrategyMode>,
}

fn set_mode(mode: &mut Option<CliMode>, next: CliMode) -> Result<(), CliError> {
    if mode.replace(next).is_some() {
        return Err(CliError::Usage(
            "choose only one mode: --validate-only, --dry-run, --shadow-live, or --kuru-live"
                .to_owned(),
        ));
    }
    Ok(())
}

fn next_cli_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, CliError> {
    args.next()
        .ok_or_else(|| CliError::Usage(format!("{flag} requires a value")))
}

fn parse_initial_strategy_mode(value: &str) -> Result<StrategyMode, CliError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "normal" => Ok(StrategyMode::Normal),
        "reduceposition" | "reduce_position" | "reduce-position" => {
            Ok(StrategyMode::ReducePosition)
        }
        "stopped" => Ok(StrategyMode::Stopped),
        _ => Err(CliError::Usage(format!(
            "--initial-strategy-mode must be Normal, ReducePosition, or Stopped; got {value}"
        ))),
    }
}

fn usage() -> &'static str {
    "usage: algo_mm_bot --config <RUNTIME_JSON> --strategy <STRATEGY_JSON> [--secrets-env PATH] [--prod-strategy-id ID] (--validate-only | --dry-run | --shadow-live | --kuru-live [--nats-url URL] [--subject SUBJECT]... [--max-messages N] [--start-running] [--initial-strategy-mode MODE] [--strategy-status-subject SUBJECT] [--strategy-control-subject SUBJECT] [--strategy-log-dir DIR|none])"
}

#[derive(Debug)]
enum CliError {
    Usage(String),
    Io(std::io::Error),
    Config(algo_mm_config::ConfigError),
    Dotenv(dotenvy::Error),
    Build(RuntimeBuildError),
    KuruClient(KuruClientError),
    Shadow(String),
    Live(String),
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(message) => message.fmt(f),
            Self::Io(error) => error.fmt(f),
            Self::Config(error) => error.fmt(f),
            Self::Dotenv(error) => error.fmt(f),
            Self::Build(error) => error.fmt(f),
            Self::KuruClient(error) => error.fmt(f),
            Self::Shadow(message) => message.fmt(f),
            Self::Live(message) => message.fmt(f),
        }
    }
}

impl From<std::io::Error> for CliError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<algo_mm_config::ConfigError> for CliError {
    fn from(error: algo_mm_config::ConfigError) -> Self {
        Self::Config(error)
    }
}

impl From<dotenvy::Error> for CliError {
    fn from(error: dotenvy::Error) -> Self {
        Self::Dotenv(error)
    }
}

impl From<RuntimeBuildError> for CliError {
    fn from(error: RuntimeBuildError) -> Self {
        Self::Build(error)
    }
}

impl From<KuruClientError> for CliError {
    fn from(error: KuruClientError) -> Self {
        Self::KuruClient(error)
    }
}

fn run_shadow_live(
    config: &RuntimeConfig,
    config_path: &PathBuf,
    prod_strategy_id: u64,
    settings: ShadowLiveSettings,
) -> Result<String, CliError> {
    let sink = open_post_trade_sink(config)?;
    let subjects = shadow_subjects(config, &settings.subjects)?;
    let mut runtime = ShadowRuntime::from_config(config, sink, prod_strategy_id)?;
    runtime.apply_initial_mode(settings.initial_strategy_mode);

    if settings.max_messages == Some(0) {
        return Ok(format!(
            "shadow-live runtime assembled: {} subjects={}",
            config_path.to_string_lossy(),
            subjects.join(",")
        ));
    }

    println!(
        "shadow-live connecting to {} subscribed to {}",
        settings.nats_label,
        subjects.join(",")
    );
    let mut client = NatsClient::connect(&settings.nats_addr, "algo-mm-shadow-bot", &subjects)
        .map_err(|error| CliError::Shadow(format!("{error:#}")))?;
    let mut stats = ShadowLiveStats::default();
    let comms = start_strategy_comms(config, prod_strategy_id, &settings)?;
    runtime.strategy_log.attach(&comms);
    runtime.publish_status_force(&comms, now_timestamp_ns());

    // However the loop ends, the strategy log's tail is only worth having if it
    // goes out before the process does.
    let result = run_shadow_live_loop(&mut runtime, &comms, &mut client, &settings, &mut stats);
    runtime.strategy_log.flush();
    result
}

fn run_shadow_live_loop(
    runtime: &mut ShadowRuntime,
    comms: &strategy_control::StrategyComms,
    client: &mut NatsClient,
    settings: &ShadowLiveSettings,
    stats: &mut ShadowLiveStats,
) -> Result<String, CliError> {
    loop {
        drain_shadow_controls(runtime, comms, stats)?;
        let Some(message) = client
            .next_message_timeout(LIVE_NATS_POLL_TIMEOUT)
            .map_err(|error| CliError::Shadow(format!("{error:#}")))?
        else {
            continue;
        };
        let packet_receive_ts = now_timestamp_ns();
        stats.messages += 1;

        match parse_market_data_envelope(&message.payload) {
            Ok(Some(envelope)) => {
                stats.record_meta(&envelope.meta);
                if let Some(packet) = envelope.packet {
                    stats.packets += 1;
                    let cycles = runtime
                        .on_market_data_packet(
                            packet,
                            action_lifecycle_from_envelope(&envelope.meta, packet_receive_ts),
                        )
                        .map_err(|error| CliError::Shadow(format!("{error:?}")))?;
                    stats.record_market_cycles(&cycles);
                    drain_shadow_venue(runtime, stats)?;
                    runtime.publish_status_if_due(comms, now_timestamp_ns());
                }
            }
            Ok(None) => stats.heartbeats += 1,
            Err(error) => {
                stats.bad_envelopes += 1;
                eprintln!(
                    "failed to parse market data envelope on {}: {error:#}",
                    message.subject
                );
            }
        }

        if settings.status_every_messages > 0
            && stats
                .messages
                .is_multiple_of(settings.status_every_messages)
        {
            println!("{}", stats.status_line(runtime.post_trade_metrics()));
        }

        if settings
            .max_messages
            .is_some_and(|max_messages| stats.messages >= max_messages)
        {
            runtime.publish_status_force(comms, now_timestamp_ns());
            return Ok(stats.status_line(runtime.post_trade_metrics()));
        }
    }
}

fn drain_shadow_venue(
    runtime: &mut ShadowRuntime,
    stats: &mut ShadowLiveStats,
) -> Result<(), CliError> {
    loop {
        let cycles = runtime
            .poll_venue()
            .map_err(|error| CliError::Shadow(format!("{error:?}")))?;
        if cycles.is_empty() {
            return Ok(());
        }
        stats.record_order_event_cycles(&cycles);
    }
}

fn drain_shadow_controls(
    runtime: &mut ShadowRuntime,
    comms: &strategy_control::StrategyComms,
    stats: &mut ShadowLiveStats,
) -> Result<(), CliError> {
    loop {
        let pending = match comms.control_rx.try_recv() {
            Ok(pending) => pending,
            Err(std::sync::mpsc::TryRecvError::Empty) => return Ok(()),
            Err(std::sync::mpsc::TryRecvError::Disconnected) => return Ok(()),
        };
        let timestamp = now_timestamp_ns();
        let response = match runtime.apply_control_command(pending.command, comms, timestamp) {
            Ok((response, cycle)) => {
                stats.record_market_cycles(std::slice::from_ref(&cycle));
                if let Some(status) = response.status.clone() {
                    publish_status_snapshot(comms, status, &mut runtime.last_status_publish);
                    runtime.status_dirty = false;
                }
                response
            }
            Err(error) => strategy_control::rejected_response(error),
        };
        let _ = pending.response_tx.send(response);
        drain_shadow_venue(runtime, stats)?;
        runtime.publish_status_if_due(comms, now_timestamp_ns());
    }
}

fn run_kuru_live(
    config: &RuntimeConfig,
    config_path: &PathBuf,
    prod_strategy_id: u64,
    settings: ShadowLiveSettings,
) -> Result<String, CliError> {
    install_shutdown_signal_handlers();
    let sink = open_post_trade_sink(config)?;
    let subjects = shadow_subjects(config, &settings.subjects)?;
    let mut runtime = KuruLiveRuntime::from_config(config, sink, prod_strategy_id)?;
    runtime.apply_initial_mode(settings.initial_strategy_mode);

    if settings.max_messages == Some(0) {
        return Ok(format!(
            "kuru-live runtime assembled: {} subjects={}",
            config_path.to_string_lossy(),
            subjects.join(",")
        ));
    }

    println!(
        "kuru-live connecting to {} subscribed to {}",
        settings.nats_label,
        subjects.join(",")
    );
    let mut client = NatsClient::connect(&settings.nats_addr, "algo-mm-kuru-live-bot", &subjects)
        .map_err(|error| CliError::Live(format!("{error:#}")))?;
    let mut stats = ShadowLiveStats::default();
    let comms = start_strategy_comms(config, prod_strategy_id, &settings)?;
    runtime.strategy_log.attach(&comms);
    runtime.publish_status_force(&comms, now_timestamp_ns());

    loop {
        if shutdown_requested() {
            return graceful_shutdown_kuru_live(&mut runtime, &mut stats, "signal");
        }
        if let Err(error) = drain_kuru_live_controls(&mut runtime, &comms, &mut stats) {
            return Err(stop_kuru_live_after_error(
                &mut runtime,
                &mut stats,
                "control_error",
                error,
            ));
        }
        if let Some(summary) = maybe_handle_kuru_cancel_reject_policy(&mut runtime, &mut stats)? {
            return Ok(summary);
        }

        let message = match client.next_message_timeout(LIVE_NATS_POLL_TIMEOUT) {
            Ok(Some(message)) => message,
            Ok(None) => continue,
            Err(_) if shutdown_requested() => {
                return graceful_shutdown_kuru_live(&mut runtime, &mut stats, "signal");
            }
            Err(error) => return Err(CliError::Live(format!("{error:#}"))),
        };
        let packet_receive_ts = now_timestamp_ns();
        stats.messages += 1;

        match parse_market_data_envelope(&message.payload) {
            Ok(Some(envelope)) => {
                stats.record_meta(&envelope.meta);
                if let Some(packet) = envelope.packet {
                    stats.packets += 1;
                    let cycles = match runtime.on_market_data_packet(
                        packet,
                        action_lifecycle_from_envelope(&envelope.meta, packet_receive_ts),
                    ) {
                        Ok(cycles) => cycles,
                        Err(error) => {
                            return Err(stop_kuru_live_after_error(
                                &mut runtime,
                                &mut stats,
                                "market_data_error",
                                error,
                            ));
                        }
                    };
                    stats.record_market_cycles(&cycles);
                    if let Err(error) = drain_kuru_live_venue(&mut runtime, &mut stats) {
                        return Err(stop_kuru_live_after_error(
                            &mut runtime,
                            &mut stats,
                            "venue_error",
                            error,
                        ));
                    }
                    if let Some(summary) =
                        maybe_handle_kuru_cancel_reject_policy(&mut runtime, &mut stats)?
                    {
                        return Ok(summary);
                    }
                    runtime.publish_status_if_due(&comms, now_timestamp_ns());
                }
            }
            Ok(None) => stats.heartbeats += 1,
            Err(error) => {
                stats.bad_envelopes += 1;
                eprintln!(
                    "failed to parse market data envelope on {}: {error:#}",
                    message.subject
                );
            }
        }

        if settings.status_every_messages > 0
            && stats
                .messages
                .is_multiple_of(settings.status_every_messages)
        {
            println!("{}", stats.status_line(runtime.post_trade_metrics()));
        }

        if settings
            .max_messages
            .is_some_and(|max_messages| stats.messages >= max_messages)
        {
            runtime.publish_status_force(&comms, now_timestamp_ns());
            return graceful_shutdown_kuru_live(&mut runtime, &mut stats, "max_messages");
        }

        if shutdown_requested() {
            return graceful_shutdown_kuru_live(&mut runtime, &mut stats, "signal");
        }
    }
}

fn stop_kuru_live_after_error(
    runtime: &mut KuruLiveRuntime,
    stats: &mut ShadowLiveStats,
    reason: &str,
    error: CliError,
) -> CliError {
    eprintln!("kuru-live fatal error ({reason}): {error}; attempting graceful shutdown");
    runtime
        .strategy_log
        .error(now_timestamp_ns(), format!("fatal {reason}: {error}"));
    let shutdown_result = graceful_shutdown_kuru_live(runtime, stats, reason);
    live_error_after_shutdown_result(error, shutdown_result)
}

fn live_error_after_shutdown_result(
    error: CliError,
    shutdown_result: Result<String, CliError>,
) -> CliError {
    let original = error.to_string();
    match shutdown_result {
        Ok(summary) => CliError::Live(format!(
            "fatal live error: {original}; graceful shutdown completed: {summary}"
        )),
        Err(shutdown_error) => CliError::Live(format!(
            "fatal live error: {original}; graceful shutdown failed: {shutdown_error}"
        )),
    }
}

/// Every kuru-live exit runs through here, so this is the one place that has to
/// get the shutdown's own log entries out before the process goes away.
fn graceful_shutdown_kuru_live(
    runtime: &mut KuruLiveRuntime,
    stats: &mut ShadowLiveStats,
    reason: &str,
) -> Result<String, CliError> {
    let result = cancel_open_orders_for_shutdown(runtime, stats, reason);
    runtime.strategy_log.flush();
    result
}

fn cancel_open_orders_for_shutdown(
    runtime: &mut KuruLiveRuntime,
    stats: &mut ShadowLiveStats,
    reason: &str,
) -> Result<String, CliError> {
    eprintln!(
        "kuru-live graceful shutdown requested ({reason}); canceling open orders for up to {}s",
        SHUTDOWN_GRACE.as_secs()
    );
    let deadline = Instant::now() + SHUTDOWN_GRACE;
    loop {
        if let Some(reason) = runtime.cancel_reject_stop_reason() {
            return Err(CliError::Live(reason));
        }
        let cycle = runtime.request_shutdown_cancels(now_timestamp_ns())?;
        stats.record_market_cycles(std::slice::from_ref(&cycle));
        drain_kuru_live_venue(runtime, stats)?;
        if let Some(reason) = runtime.cancel_reject_stop_reason() {
            return Err(CliError::Live(reason));
        }

        let open_orders = runtime.open_order_count();
        if open_orders == 0 || Instant::now() >= deadline {
            return Ok(format!(
                "kuru-live graceful shutdown reason={reason} open_orders={open_orders} {}",
                stats.status_line(runtime.post_trade_metrics())
            ));
        }

        thread::sleep(SHUTDOWN_POLL_INTERVAL);
    }
}

fn maybe_handle_kuru_cancel_reject_policy(
    runtime: &mut KuruLiveRuntime,
    stats: &mut ShadowLiveStats,
) -> Result<Option<String>, CliError> {
    if let Some(reason) = runtime.cancel_reject_stop_reason() {
        runtime
            .strategy_log
            .error(now_timestamp_ns(), format!("stopping: {reason}"));
        runtime.strategy_log.flush();
        return Err(CliError::Live(reason));
    }
    if let Some(reason) = runtime.take_cancel_reject_shutdown_reason() {
        runtime
            .strategy_log
            .error(now_timestamp_ns(), format!("graceful shutdown: {reason}"));
        return graceful_shutdown_kuru_live(runtime, stats, &reason).map(Some);
    }
    Ok(None)
}

fn drain_kuru_live_venue(
    runtime: &mut KuruLiveRuntime,
    stats: &mut ShadowLiveStats,
) -> Result<(), CliError> {
    loop {
        let cycles = runtime
            .poll_venue()
            .map_err(|error| CliError::Live(format!("{error:?}")))?;
        if cycles.is_empty() {
            return Ok(());
        }
        stats.record_order_event_cycles(&cycles);
    }
}

fn drain_kuru_live_controls(
    runtime: &mut KuruLiveRuntime,
    comms: &strategy_control::StrategyComms,
    stats: &mut ShadowLiveStats,
) -> Result<(), CliError> {
    loop {
        let pending = match comms.control_rx.try_recv() {
            Ok(pending) => pending,
            Err(std::sync::mpsc::TryRecvError::Empty) => return Ok(()),
            Err(std::sync::mpsc::TryRecvError::Disconnected) => return Ok(()),
        };
        let timestamp = now_timestamp_ns();
        let response = match runtime.apply_control_command(pending.command, comms, timestamp) {
            Ok((response, cycle)) => {
                stats.record_market_cycles(std::slice::from_ref(&cycle));
                if let Some(status) = response.status.clone() {
                    publish_status_snapshot(comms, status, &mut runtime.last_status_publish);
                    runtime.status_dirty = false;
                }
                response
            }
            Err(error) => strategy_control::rejected_response(error),
        };
        let _ = pending.response_tx.send(response);
        drain_kuru_live_venue(runtime, stats)?;
        runtime.publish_status_if_due(comms, now_timestamp_ns());
    }
}

type KuruLiveClient = GuardedKuruExecutionClient<KuruAsyncExecutionClient>;
type KuruLiveVenue = KuruLiveSafetyVenue<KuruLiveClient>;
type KuruLiveRunner = StrategyRunner<KuruLiveVenue, RuntimePostTradeSink>;

struct KuruLiveSafetyVenue<C> {
    inner: KuruExecutionVenue<C>,
    live_venue_order_ids: BTreeSet<VenueOrderId>,
    client_venue_order_ids: BTreeMap<ClientOrderId, VenueOrderId>,
    pending_events: VecDeque<TimedOrderEvent>,
    pending_action_lifecycle_timestamps: VecDeque<TimedActionLifecycle>,
}

impl<C> KuruLiveSafetyVenue<C> {
    fn new(inner: KuruExecutionVenue<C>) -> Self {
        Self {
            inner,
            live_venue_order_ids: BTreeSet::new(),
            client_venue_order_ids: BTreeMap::new(),
            pending_events: VecDeque::new(),
            pending_action_lifecycle_timestamps: VecDeque::new(),
        }
    }

    fn apply_market_data_packet(&mut self, packet: &MarketDataPacket) {
        for update in packet.updates() {
            if update.instrument() != &self.inner.market().instrument {
                continue;
            }
            if let Some(snapshot) = update.as_book_snapshot() {
                self.apply_book_snapshot(snapshot);
            }
            if let Some(order_update) = update.as_order_book_update() {
                let venue_order_id = VenueOrderId::from(order_update.order_id.as_str());
                if order_update.order_qty_after > f64::EPSILON {
                    self.live_venue_order_ids.insert(venue_order_id);
                } else {
                    self.live_venue_order_ids.remove(&venue_order_id);
                }
            }
        }
    }

    fn apply_book_snapshot(&mut self, snapshot: &BookSnapshot) {
        let mut venue_order_ids = BTreeSet::new();
        collect_named_venue_order_ids(&snapshot.bids, &mut venue_order_ids);
        collect_named_venue_order_ids(&snapshot.asks, &mut venue_order_ids);
        if !venue_order_ids.is_empty() {
            self.live_venue_order_ids = venue_order_ids;
        }
    }

    fn record_order_event(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::Accepted {
                client_order_id,
                venue_order_id,
                ..
            } => {
                self.live_venue_order_ids.insert(venue_order_id.clone());
                self.client_venue_order_ids
                    .insert(client_order_id.clone(), venue_order_id.clone());
            }
            OrderEvent::CancelAccepted {
                client_order_id, ..
            }
            | OrderEvent::Expired {
                client_order_id, ..
            } => self.forget_client_order(client_order_id),
            _ => {}
        }
    }

    fn forget_client_order(&mut self, client_order_id: &ClientOrderId) {
        if let Some(venue_order_id) = self.client_venue_order_ids.remove(client_order_id) {
            self.live_venue_order_ids.remove(&venue_order_id);
        }
    }

    /// Expire, rather than send, a cancel for an order absent from the local
    /// order book; on chain it would revert.
    fn suppress_absent_cancel(&mut self, request: &CancelOrderRequest) -> bool {
        let Some(venue_order_id) = request.venue_order_id.as_ref() else {
            return false;
        };
        if self.live_venue_order_ids.contains(venue_order_id) {
            return false;
        }
        eprintln!(
            "kuru-live suppressing cancel for {} venue_order_id={} because it is absent from the local order book",
            request.client_order_id, venue_order_id
        );
        self.forget_client_order(&request.client_order_id);
        let client_order_id = request.client_order_id.clone();
        self.pending_events
            .push_back(TimedOrderEvent::untimed(OrderEvent::Expired {
                timestamp: request.timestamp,
                client_order_id: client_order_id.clone(),
                transaction_hash: None,
            }));
        self.pending_action_lifecycle_timestamps
            .push_back(TimedActionLifecycle::new(
                client_order_id,
                ActionLifecycleTimestamps::default(),
            ));
        true
    }

    fn poll_events(&mut self) -> Vec<TimedOrderEvent> {
        let events = self.pending_events.drain(..).collect::<Vec<_>>();
        for timed_event in events.iter() {
            self.record_order_event(&timed_event.event);
        }
        events
    }
}

impl<C: KuruExecutionClient> ExecutionVenue for KuruLiveSafetyVenue<C> {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.inner.submit(request)
    }

    fn modify(&mut self, request: ModifyOrderRequest) -> Result<(), ExecutionError> {
        self.inner.modify(request)
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        if self.suppress_absent_cancel(&request) {
            return Ok(());
        }
        self.inner.cancel(request)
    }

    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        let mut completed = Vec::new();
        let requests: Vec<OrderRequest> = requests
            .iter()
            .filter(|request| {
                if let OrderRequest::Cancel(cancel) = request
                    && self.suppress_absent_cancel(cancel)
                {
                    completed.push(cancel.client_order_id.clone());
                    return false;
                }
                true
            })
            .cloned()
            .collect();
        self.inner.send_batch(&requests).map_err(|mut error| {
            error.sent_client_order_ids.extend(completed);
            error
        })
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.poll_with_timing()
            .into_iter()
            .map(|timed_event| timed_event.event)
            .collect()
    }

    fn poll_with_timing(&mut self) -> Vec<TimedOrderEvent> {
        self.pending_events.extend(self.inner.poll_with_timing());
        self.poll_events()
    }

    fn defers_action_records_until_timing(&self) -> bool {
        self.inner.defers_action_records_until_timing()
    }

    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        let mut actions = self
            .pending_action_lifecycle_timestamps
            .drain(..)
            .collect::<Vec<_>>();
        actions.extend(self.inner.poll_action_lifecycle_timestamps());
        actions
    }

    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.inner.check_health()
    }
}

fn collect_named_venue_order_ids(
    levels: &[algo_mm_feed::FeedBookLevel],
    venue_order_ids: &mut BTreeSet<VenueOrderId>,
) {
    for level in levels {
        for order in &level.orders {
            if order.quantity > f64::EPSILON
                && let Some(order_id) = order.order_id.as_ref()
            {
                venue_order_ids.insert(VenueOrderId::from(order_id.as_str()));
            }
        }
    }
}

#[derive(Default)]
struct CancelRejectPolicy {
    counts: BTreeMap<ClientOrderId, usize>,
    shutdown_client_order_id: Option<ClientOrderId>,
    stop_client_order_id: Option<ClientOrderId>,
}

impl CancelRejectPolicy {
    fn record_cycles(&mut self, cycles: &[StrategyEngineOrderEventCycle]) {
        for cycle in cycles {
            if let Some(event) = cycle.applied_order_event.as_ref() {
                self.record_applied_order_event(event);
            }
        }
    }

    fn record_applied_order_event(&mut self, event: &OrderEvent) {
        match event {
            OrderEvent::CancelRejected { reason, .. } if reason == CANCEL_BATCH_ROLLBACK_REASON => {
            }
            OrderEvent::CancelRejected {
                client_order_id, ..
            } => {
                let count = self.counts.entry(client_order_id.clone()).or_default();
                *count += 1;
                if *count == 3 && self.shutdown_client_order_id.is_none() {
                    eprintln!(
                        "kuru-live cancel rejected 3 times for {}; requesting graceful shutdown",
                        client_order_id
                    );
                    self.shutdown_client_order_id = Some(client_order_id.clone());
                }
                if *count >= 6 && self.stop_client_order_id.is_none() {
                    eprintln!(
                        "kuru-live cancel rejected 6 times for {}; stopping immediately",
                        client_order_id
                    );
                    self.stop_client_order_id = Some(client_order_id.clone());
                }
            }
            OrderEvent::CancelAccepted {
                client_order_id, ..
            }
            | OrderEvent::Expired {
                client_order_id, ..
            }
            | OrderEvent::Rejected {
                client_order_id, ..
            } => {
                self.counts.remove(client_order_id);
            }
            _ => {}
        }
    }

    fn take_shutdown_reason(&mut self) -> Option<String> {
        self.shutdown_client_order_id.take().map(|client_order_id| {
            format!(
                "cancel_rejected_threshold client_order_id={} rejects=3",
                client_order_id
            )
        })
    }

    fn stop_reason(&self) -> Option<String> {
        self.stop_client_order_id.as_ref().map(|client_order_id| {
            format!(
                "cancel_rejected_limit client_order_id={} rejects=6",
                client_order_id
            )
        })
    }
}

struct KuruLiveRuntime {
    runner: KuruLiveRunner,
    event_loop: VenueEventLoop,
    last_metrics: Option<StrategyMetrics>,
    status_sequence: u64,
    last_status_publish: Option<Instant>,
    status_dirty: bool,
    action_diagnostics: strategy_control::StrategyActionDiagnostics,
    cancel_reject_policy: CancelRejectPolicy,
    strategy_log: strategy_control::StrategyLog,
}

impl KuruLiveRuntime {
    fn from_config(
        config: &RuntimeConfig,
        sink: RuntimePostTradeSink,
        prod_strategy_id: u64,
    ) -> Result<Self, CliError> {
        let signal_registry = SignalRegistry::with_builtins();
        let market = build_kuru_market(&config.venue)?;
        let tx_client = KuruRpcTransactionClient::from_env()?;
        let params = tx_client.fetch_orderbook_params(&market.market_address)?;
        let onchain_client = KuruAsyncExecutionClient::new(tx_client, params);
        let runner = build_guarded_kuru_runner_with_prod_strategy_id(
            config,
            onchain_client,
            sink,
            &signal_registry,
            prod_strategy_id,
        )?;
        let runner = StrategyRunner::new(
            runner.engine,
            KuruLiveSafetyVenue::new(runner.venue),
            runner.post_trade_sink,
        );
        let mut runner = runner;
        runner.enable_wall_clock_lifecycle_timestamps();
        let clock_config = EventLoopClockConfig::from_signal_configs(&config.strategy.signals)
            .map_err(RuntimeBuildError::from)?;
        let event_loop = VenueEventLoop::live(clock_config);
        Ok(Self {
            runner,
            event_loop,
            last_metrics: None,
            status_sequence: 0,
            last_status_publish: None,
            status_dirty: false,
            action_diagnostics: strategy_control::StrategyActionDiagnostics::default(),
            cancel_reject_policy: CancelRejectPolicy::default(),
            strategy_log: strategy_control::StrategyLog::disabled(),
        })
    }

    fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
        action_lifecycle_timestamps: ActionLifecycleTimestamps,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let (cycles, order_event_cycles) = {
            let mut handler = KuruLiveRuntimeLoopHandler {
                runner: &mut self.runner,
                action_lifecycle_timestamps,
                cycles: Vec::new(),
                order_event_cycles: Vec::new(),
            };
            self.event_loop
                .process_live_packet(packet, &mut handler)
                .map_err(|error| CliError::Live(format!("{error:?}")))?;
            (handler.cycles, handler.order_event_cycles)
        };
        self.record_order_event_cycles(&order_event_cycles);
        self.record_market_cycles(&cycles);
        Ok(cycles)
    }

    fn poll_venue(&mut self) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        self.runner
            .poll_venue()
            .map(|cycles| {
                self.record_order_event_cycles(&cycles);
                cycles
            })
            .map_err(|error| CliError::Live(format!("{error:?}")))
    }

    fn request_shutdown_cancels(
        &mut self,
        timestamp: u64,
    ) -> Result<StrategyEngineCycle, CliError> {
        self.runner
            .request_shutdown_cancels(timestamp)
            .map(|cycle| {
                self.record_market_cycles(std::slice::from_ref(&cycle));
                cycle
            })
            .map_err(|error| CliError::Live(format!("{error:?}")))
    }

    fn open_order_count(&self) -> usize {
        self.runner
            .engine
            .order_manager
            .orders()
            .values()
            .filter(|order| order.is_open())
            .count()
    }

    fn post_trade_metrics(&self) -> algo_mm_post_trade::AsyncPostTradeMetrics {
        self.runner.post_trade_sink.metrics()
    }

    fn apply_initial_mode(&mut self, mode: Option<StrategyMode>) {
        if let Some(mode) = mode {
            self.runner.engine.strategy.state.mode = mode;
        }
    }

    fn publish_status_force(&mut self, comms: &strategy_control::StrategyComms, timestamp: u64) {
        let snapshot = next_status_snapshot(
            &self.runner.engine,
            self.last_metrics,
            &mut self.status_sequence,
            comms,
            timestamp,
            self.action_diagnostics,
        );
        publish_status_snapshot(comms, snapshot, &mut self.last_status_publish);
        self.status_dirty = false;
    }

    fn publish_status_if_due(&mut self, comms: &strategy_control::StrategyComms, timestamp: u64) {
        if self.status_dirty || status_publish_due(self.last_status_publish) {
            self.publish_status_force(comms, timestamp);
        }
    }

    fn apply_control_command(
        &mut self,
        command: strategy_control::StrategyControlCommand,
        comms: &strategy_control::StrategyComms,
        timestamp: u64,
    ) -> Result<
        (
            strategy_control::StrategyControlResponse,
            StrategyEngineCycle,
        ),
        String,
    > {
        let message = strategy_control::apply_control_command(
            &mut self.runner.engine,
            self.last_metrics,
            &command,
        )?;
        let cycle = self
            .runner
            .on_manual_control(timestamp)
            .map_err(|error| format!("{error:?}"))?;
        self.record_market_cycles(std::slice::from_ref(&cycle));
        let snapshot = next_status_snapshot(
            &self.runner.engine,
            self.last_metrics,
            &mut self.status_sequence,
            comms,
            timestamp,
            self.action_diagnostics,
        );
        Ok((
            strategy_control::accepted_response(message, snapshot),
            cycle,
        ))
    }

    fn record_market_cycles(&mut self, cycles: &[StrategyEngineCycle]) {
        if market_cycles_change_order_state(cycles) {
            self.status_dirty = true;
        }
        for cycle in cycles {
            record_action_diagnostics(&mut self.action_diagnostics, &cycle.action_records);
            self.last_metrics = cycle.metrics;
        }
        self.strategy_log.publish(market_cycle_log_entries(cycles));
    }

    fn record_order_event_cycles(&mut self, cycles: &[StrategyEngineOrderEventCycle]) {
        if order_event_cycles_change_order_state(cycles) {
            self.status_dirty = true;
        }
        for cycle in cycles {
            record_action_diagnostics(&mut self.action_diagnostics, &cycle.action_records);
            self.last_metrics = cycle.metrics;
        }
        self.strategy_log.publish(order_event_cycle_log_entries(
            cycles,
            &self.runner.engine.order_manager,
        ));
        self.cancel_reject_policy.record_cycles(cycles);
    }

    fn take_cancel_reject_shutdown_reason(&mut self) -> Option<String> {
        self.cancel_reject_policy.take_shutdown_reason()
    }

    fn cancel_reject_stop_reason(&self) -> Option<String> {
        self.cancel_reject_policy.stop_reason()
    }
}

fn now_timestamp_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

fn action_lifecycle_from_envelope(
    meta: &EnvelopeMeta,
    packet_receive_ts: u64,
) -> ActionLifecycleTimestamps {
    ActionLifecycleTimestamps {
        source_event_ts: meta.event_ts_ns,
        feed_receive_ts: meta.received_ts_ns,
        packet_publish_ts: meta.published_ts_ns,
        packet_receive_ts: Some(packet_receive_ts),
        ..ActionLifecycleTimestamps::default()
    }
}

fn strategy_id_for_config(config: &RuntimeConfig) -> Result<String, CliError> {
    config
        .strategy_id
        .as_ref()
        .map(ToString::to_string)
        .ok_or_else(|| CliError::Usage("runtime config is missing strategy_id".to_owned()))
}

fn start_strategy_comms(
    config: &RuntimeConfig,
    prod_strategy_id: u64,
    settings: &ShadowLiveSettings,
) -> Result<strategy_control::StrategyComms, CliError> {
    Ok(strategy_control::StrategyComms::start(
        settings.nats_addr.clone(),
        strategy_id_for_config(config)?,
        prod_strategy_id,
        settings.strategy_status_subject.clone(),
        settings.strategy_control_subject.clone(),
        strategy_log_dir(config, settings),
    ))
}

/// Where this run's strategy log file goes. `--strategy-log-dir` wins; `none`
/// turns the file off; otherwise it sits beside the post-trade output, the
/// directory the runtime config already names for this strategy's per-run files.
fn strategy_log_dir(config: &RuntimeConfig, settings: &ShadowLiveSettings) -> Option<PathBuf> {
    match settings.strategy_log_dir.as_deref() {
        Some(dir) if dir == Path::new(strategy_control::NO_LOG_DIR) => None,
        Some(dir) => Some(dir.to_path_buf()),
        None => Some(
            Path::new(config.post_trade.as_ref()?.jsonl_path.as_ref()?)
                .parent()?
                .join("strategy_log"),
        ),
    }
}

fn next_status_snapshot(
    engine: &StrategyEngine,
    last_metrics: Option<StrategyMetrics>,
    status_sequence: &mut u64,
    comms: &strategy_control::StrategyComms,
    timestamp: u64,
    action_diagnostics: strategy_control::StrategyActionDiagnostics,
) -> strategy_control::StrategyStatusSnapshot {
    *status_sequence = status_sequence.saturating_add(1);
    strategy_control::build_status_snapshot(
        engine,
        &comms.context,
        *status_sequence,
        timestamp,
        last_metrics,
        action_diagnostics,
    )
}

fn publish_status_snapshot(
    comms: &strategy_control::StrategyComms,
    snapshot: strategy_control::StrategyStatusSnapshot,
    last_status_publish: &mut Option<Instant>,
) {
    comms.telemetry.publish(snapshot);
    *last_status_publish = Some(Instant::now());
}

fn status_publish_due(last_status_publish: Option<Instant>) -> bool {
    last_status_publish.is_none_or(|instant| instant.elapsed() >= STRATEGY_STATUS_INTERVAL)
}

fn market_cycles_change_order_state(cycles: &[StrategyEngineCycle]) -> bool {
    cycles
        .iter()
        .any(|cycle| !cycle.order_requests.is_empty() || !cycle.action_records.is_empty())
}

fn order_event_cycles_change_order_state(cycles: &[StrategyEngineOrderEventCycle]) -> bool {
    cycles.iter().any(|cycle| {
        cycle.response_order_event.is_some()
            || cycle.applied_order_event.is_some()
            || cycle.fill_record.is_some()
            || !cycle.order_requests.is_empty()
            || !cycle.action_records.is_empty()
    })
}

fn market_cycle_log_entries(
    cycles: &[StrategyEngineCycle],
) -> Vec<strategy_control::StrategyLogEntry> {
    cycles
        .iter()
        .flat_map(|cycle| strategy_control::action_entries(&cycle.action_records))
        .collect()
}

/// The order event first, then the actions it triggered.
fn order_event_cycle_log_entries(
    cycles: &[StrategyEngineOrderEventCycle],
    orders: &OrderManager,
) -> Vec<strategy_control::StrategyLogEntry> {
    cycles
        .iter()
        .flat_map(|cycle| {
            cycle
                .applied_order_event
                .as_ref()
                .and_then(|event| strategy_control::order_event_entry(event, orders))
                .into_iter()
                .chain(strategy_control::action_entries(&cycle.action_records))
        })
        .collect()
}

fn record_action_diagnostics(
    diagnostics: &mut strategy_control::StrategyActionDiagnostics,
    records: &[ActionRecord],
) {
    for record in records {
        match record.action_type {
            ActionType::Submit | ActionType::IocSubmit => {
                diagnostics.submit_actions_sent = diagnostics.submit_actions_sent.saturating_add(1);
            }
            ActionType::Cancel => {
                diagnostics.cancel_actions_sent = diagnostics.cancel_actions_sent.saturating_add(1);
            }
            ActionType::Modify => {}
        }
    }
}

struct KuruLiveRuntimeLoopHandler<'a> {
    runner: &'a mut KuruLiveRunner,
    action_lifecycle_timestamps: ActionLifecycleTimestamps,
    cycles: Vec<StrategyEngineCycle>,
    order_event_cycles: Vec<StrategyEngineOrderEventCycle>,
}

impl EventLoopHandler for KuruLiveRuntimeLoopHandler<'_> {
    type Error = CliError;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
        if tick.time_clock {
            self.cycles.push(
                self.runner
                    .on_time_clock(tick.timestamp_ns)
                    .map_err(|error| CliError::Live(format!("{error:?}")))?,
            );
        }
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error> {
        self.runner.venue.apply_market_data_packet(&packet);
        self.order_event_cycles.extend(
            process_kuru_market_data_order_fills(self.runner, &packet)
                .map_err(|error| CliError::Live(format!("{error:?}")))?,
        );
        self.cycles.push(
            self.runner
                .on_market_data_packet_with_action_lifecycle(
                    packet,
                    self.action_lifecycle_timestamps,
                )
                .map_err(|error| CliError::Live(format!("{error:?}")))?,
        );
        Ok(())
    }
}

struct ShadowRuntime {
    runner: StrategyRunner<ShadowExecutionVenue, RuntimePostTradeSink>,
    event_loop: VenueEventLoop,
    last_metrics: Option<StrategyMetrics>,
    status_sequence: u64,
    last_status_publish: Option<Instant>,
    status_dirty: bool,
    action_diagnostics: strategy_control::StrategyActionDiagnostics,
    strategy_log: strategy_control::StrategyLog,
}

impl ShadowRuntime {
    fn from_config(
        config: &RuntimeConfig,
        sink: RuntimePostTradeSink,
        prod_strategy_id: u64,
    ) -> Result<Self, RuntimeBuildError> {
        let signal_registry = SignalRegistry::with_builtins();
        let engine = build_strategy_engine_with_prod_strategy_id(
            config,
            &signal_registry,
            prod_strategy_id,
        )?;
        let event_loop = VenueEventLoop::live(EventLoopClockConfig::from_signal_configs(
            &config.strategy.signals,
        )?);
        let mut runner = StrategyRunner::new(engine, ShadowExecutionVenue::default(), sink);
        runner.enable_wall_clock_lifecycle_timestamps();
        Ok(Self {
            runner,
            event_loop,
            last_metrics: None,
            status_sequence: 0,
            last_status_publish: None,
            status_dirty: false,
            action_diagnostics: strategy_control::StrategyActionDiagnostics::default(),
            strategy_log: strategy_control::StrategyLog::disabled(),
        })
    }

    fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
        action_lifecycle_timestamps: ActionLifecycleTimestamps,
    ) -> Result<Vec<StrategyEngineCycle>, CliError> {
        let cycles = {
            let mut handler = ShadowRuntimeLoopHandler {
                runner: &mut self.runner,
                action_lifecycle_timestamps,
                cycles: Vec::new(),
            };
            self.event_loop
                .process_live_packet(packet, &mut handler)
                .map_err(|error| CliError::Shadow(format!("{error:?}")))?;
            handler.cycles
        };
        self.record_market_cycles(&cycles);
        Ok(cycles)
    }

    fn poll_venue(&mut self) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        self.runner
            .poll_venue()
            .map(|cycles| {
                self.record_order_event_cycles(&cycles);
                cycles
            })
            .map_err(|error| CliError::Shadow(format!("{error:?}")))
    }

    fn post_trade_metrics(&self) -> algo_mm_post_trade::AsyncPostTradeMetrics {
        self.runner.post_trade_sink.metrics()
    }

    fn apply_initial_mode(&mut self, mode: Option<StrategyMode>) {
        if let Some(mode) = mode {
            self.runner.engine.strategy.state.mode = mode;
        }
    }

    fn publish_status_force(&mut self, comms: &strategy_control::StrategyComms, timestamp: u64) {
        let snapshot = next_status_snapshot(
            &self.runner.engine,
            self.last_metrics,
            &mut self.status_sequence,
            comms,
            timestamp,
            self.action_diagnostics,
        );
        publish_status_snapshot(comms, snapshot, &mut self.last_status_publish);
        self.status_dirty = false;
    }

    fn publish_status_if_due(&mut self, comms: &strategy_control::StrategyComms, timestamp: u64) {
        if self.status_dirty || status_publish_due(self.last_status_publish) {
            self.publish_status_force(comms, timestamp);
        }
    }

    fn apply_control_command(
        &mut self,
        command: strategy_control::StrategyControlCommand,
        comms: &strategy_control::StrategyComms,
        timestamp: u64,
    ) -> Result<
        (
            strategy_control::StrategyControlResponse,
            StrategyEngineCycle,
        ),
        String,
    > {
        let message = strategy_control::apply_control_command(
            &mut self.runner.engine,
            self.last_metrics,
            &command,
        )?;
        let cycle = self
            .runner
            .on_manual_control(timestamp)
            .map_err(|error| format!("{error:?}"))?;
        self.record_market_cycles(std::slice::from_ref(&cycle));
        let snapshot = next_status_snapshot(
            &self.runner.engine,
            self.last_metrics,
            &mut self.status_sequence,
            comms,
            timestamp,
            self.action_diagnostics,
        );
        Ok((
            strategy_control::accepted_response(message, snapshot),
            cycle,
        ))
    }

    fn record_market_cycles(&mut self, cycles: &[StrategyEngineCycle]) {
        if market_cycles_change_order_state(cycles) {
            self.status_dirty = true;
        }
        for cycle in cycles {
            record_action_diagnostics(&mut self.action_diagnostics, &cycle.action_records);
            self.last_metrics = cycle.metrics;
        }
        self.strategy_log.publish(market_cycle_log_entries(cycles));
    }

    fn record_order_event_cycles(&mut self, cycles: &[StrategyEngineOrderEventCycle]) {
        if order_event_cycles_change_order_state(cycles) {
            self.status_dirty = true;
        }
        for cycle in cycles {
            record_action_diagnostics(&mut self.action_diagnostics, &cycle.action_records);
            self.last_metrics = cycle.metrics;
        }
        self.strategy_log.publish(order_event_cycle_log_entries(
            cycles,
            &self.runner.engine.order_manager,
        ));
    }
}

struct ShadowRuntimeLoopHandler<'a> {
    runner: &'a mut StrategyRunner<ShadowExecutionVenue, RuntimePostTradeSink>,
    action_lifecycle_timestamps: ActionLifecycleTimestamps,
    cycles: Vec<StrategyEngineCycle>,
}

impl EventLoopHandler for ShadowRuntimeLoopHandler<'_> {
    type Error = CliError;

    fn on_clock_tick(&mut self, tick: ClockTick) -> Result<(), Self::Error> {
        if tick.time_clock {
            self.cycles.push(
                self.runner
                    .on_time_clock(tick.timestamp_ns)
                    .map_err(runner_error)?,
            );
        }
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> Result<(), Self::Error> {
        self.cycles.push(
            self.runner
                .on_market_data_packet_with_action_lifecycle(
                    packet,
                    self.action_lifecycle_timestamps,
                )
                .map_err(runner_error)?,
        );
        Ok(())
    }
}

fn runner_error<E: fmt::Debug>(error: StrategyRunnerError<E>) -> CliError {
    CliError::Shadow(format!("{error:?}"))
}

fn shadow_subjects(
    config: &RuntimeConfig,
    configured_subjects: &[String],
) -> Result<Vec<String>, CliError> {
    if !configured_subjects.is_empty() {
        return Ok(configured_subjects.to_vec());
    }

    let mut subjects = Vec::new();
    for feed in &config.strategy.feeds {
        let Some(instrument) = feed.params.get("instrument").and_then(Value::as_str) else {
            return Err(CliError::Shadow(
                "strategy feed is missing string instrument".to_owned(),
            ));
        };
        subjects.push(market_data_subject_for_instrument(
            &InstrumentId::from(instrument),
            "default",
        ));
    }
    subjects.sort();
    subjects.dedup();
    if subjects.is_empty() {
        return Err(CliError::Shadow(
            "shadow-live requires at least one strategy feed or --subject".to_owned(),
        ));
    }
    Ok(subjects)
}

#[derive(Default)]
struct ShadowLiveStats {
    messages: u64,
    heartbeats: u64,
    bad_envelopes: u64,
    packets: u64,
    market_cycles: u64,
    order_event_cycles: u64,
    order_requests: u64,
    action_records: u64,
    fill_records: u64,
    last_event_ts_by_instrument: BTreeMap<String, u64>,
}

impl ShadowLiveStats {
    fn record_meta(&mut self, meta: &EnvelopeMeta) {
        if let Some(timestamp) = meta
            .event_ts_ns
            .or(meta.normalized_ts_ns)
            .or(meta.received_ts_ns)
            .or(meta.published_ts_ns)
        {
            self.last_event_ts_by_instrument
                .insert(meta.instrument.to_string(), timestamp);
        }
    }

    fn record_market_cycles(&mut self, cycles: &[algo_mm_strategy::StrategyEngineCycle]) {
        self.market_cycles += cycles.len() as u64;
        for cycle in cycles {
            self.order_requests += cycle.order_requests.len() as u64;
            self.action_records += cycle.action_records.len() as u64;
        }
    }

    fn record_order_event_cycles(
        &mut self,
        cycles: &[algo_mm_strategy::StrategyEngineOrderEventCycle],
    ) {
        self.order_event_cycles += cycles.len() as u64;
        for cycle in cycles {
            self.order_requests += cycle.order_requests.len() as u64;
            self.action_records += cycle.action_records.len() as u64;
            if cycle.fill_record.is_some() {
                self.fill_records += 1;
            }
        }
    }

    fn status_line(&self, post_trade: algo_mm_post_trade::AsyncPostTradeMetrics) -> String {
        let feeds = self
            .last_event_ts_by_instrument
            .iter()
            .map(|(instrument, timestamp)| format!("{instrument}:{timestamp}"))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            "shadow-live messages={} packets={} heartbeats={} bad_envelopes={} market_cycles={} order_event_cycles={} order_requests={} action_records={} fills={} post_trade_enqueued={} post_trade_dropped_full={} post_trade_dropped_disconnected={} post_trade_write_errors={} last_event_ts=[{}]",
            self.messages,
            self.packets,
            self.heartbeats,
            self.bad_envelopes,
            self.market_cycles,
            self.order_event_cycles,
            self.order_requests,
            self.action_records,
            self.fill_records,
            post_trade.enqueued,
            post_trade.dropped_full,
            post_trade.dropped_disconnected,
            post_trade.write_errors,
            feeds
        )
    }
}

struct NoopKuruClient;

impl KuruExecutionClient for NoopKuruClient {
    fn submit_limit(&mut self, _request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
        Ok(())
    }

    fn submit_ioc(&mut self, _request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
        Ok(())
    }

    fn modify_order(&mut self, _request: KuruModifyOrderRequest) -> Result<(), KuruClientError> {
        Ok(())
    }

    fn cancel_order(&mut self, _request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
        Ok(())
    }

    fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
        Vec::new()
    }
}

#[derive(Default)]
struct ShadowExecutionVenue {
    next_venue_order_id: u64,
    events: VecDeque<OrderEvent>,
}

impl ShadowExecutionVenue {
    fn next_venue_order_id(&mut self) -> VenueOrderId {
        self.next_venue_order_id += 1;
        VenueOrderId::from(format!("shadow-{}", self.next_venue_order_id))
    }
}

impl ExecutionVenue for ShadowExecutionVenue {
    fn submit(&mut self, request: SubmitOrderRequest) -> Result<(), ExecutionError> {
        let venue_order_id = self.next_venue_order_id();
        let timestamp = request.timestamp;
        let client_order_id = request.client_order_id;
        let time_in_force = request.time_in_force;
        self.events.push_back(OrderEvent::Accepted {
            timestamp,
            client_order_id: client_order_id.clone(),
            venue_order_id,
            transaction_hash: None,
        });
        if time_in_force == algo_mm_core::TimeInForce::Ioc {
            self.events.push_back(OrderEvent::Expired {
                timestamp,
                client_order_id,
                transaction_hash: None,
            });
        }
        Ok(())
    }

    fn modify(&mut self, request: ModifyOrderRequest) -> Result<(), ExecutionError> {
        self.events.push_back(OrderEvent::ModifyAccepted {
            timestamp: request.timestamp,
            client_order_id: request.client_order_id,
            price: request.price,
            quantity: request.quantity,
            transaction_hash: None,
        });
        Ok(())
    }

    fn cancel(&mut self, request: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.events.push_back(OrderEvent::CancelAccepted {
            timestamp: request.timestamp,
            client_order_id: request.client_order_id,
            transaction_hash: None,
        });
        Ok(())
    }

    fn poll(&mut self) -> Vec<OrderEvent> {
        self.events.drain(..).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_venues::kuru::KuruMarket;

    #[test]
    fn parses_validate_only_args() {
        assert_eq!(
            CliArgs::parse([
                "--config".to_owned(),
                "bot.json".to_owned(),
                "--strategy".to_owned(),
                "strategy.json".to_owned(),
                "--validate-only".to_owned()
            ])
            .unwrap(),
            CliArgs {
                config_path: PathBuf::from("bot.json"),
                strategy_path: PathBuf::from("strategy.json"),
                secrets_env_path: None,
                mode: CliMode::ValidateOnly,
                prod_strategy_id: 0,
            }
        );
    }

    #[test]
    fn parses_dry_run_args() {
        assert_eq!(
            CliArgs::parse([
                "--dry-run".to_owned(),
                "--config".to_owned(),
                "bot.json".to_owned(),
                "--strategy".to_owned(),
                "strategy.json".to_owned(),
            ])
            .unwrap(),
            CliArgs {
                config_path: PathBuf::from("bot.json"),
                strategy_path: PathBuf::from("strategy.json"),
                secrets_env_path: None,
                mode: CliMode::DryRun,
                prod_strategy_id: 0,
            }
        );
    }

    #[test]
    fn parses_prod_strategy_id() {
        assert_eq!(
            CliArgs::parse([
                "--dry-run".to_owned(),
                "--prod-strategy-id".to_owned(),
                "42".to_owned(),
                "--config".to_owned(),
                "bot.json".to_owned(),
                "--strategy".to_owned(),
                "strategy.json".to_owned(),
            ])
            .unwrap(),
            CliArgs {
                config_path: PathBuf::from("bot.json"),
                strategy_path: PathBuf::from("strategy.json"),
                secrets_env_path: None,
                mode: CliMode::DryRun,
                prod_strategy_id: 42,
            }
        );
    }

    #[test]
    fn parses_shadow_live_args_after_mode_flag() {
        assert_eq!(
            CliArgs::parse([
                "--config".to_owned(),
                "bot.json".to_owned(),
                "--strategy".to_owned(),
                "strategy.json".to_owned(),
                "--shadow-live".to_owned(),
                "--nats-url".to_owned(),
                "nats://localhost:4223".to_owned(),
                "--subject".to_owned(),
                "md.kuru.xaut0usdc.default".to_owned(),
                "--max-messages".to_owned(),
                "10".to_owned(),
                "--status-every-messages".to_owned(),
                "5".to_owned(),
            ])
            .unwrap(),
            CliArgs {
                config_path: PathBuf::from("bot.json"),
                strategy_path: PathBuf::from("strategy.json"),
                secrets_env_path: None,
                mode: CliMode::ShadowLive(ShadowLiveSettings {
                    nats_label: "nats://localhost:4223".to_owned(),
                    nats_addr: "localhost:4223".to_owned(),
                    subjects: vec!["md.kuru.xaut0usdc.default".to_owned()],
                    max_messages: Some(10),
                    status_every_messages: 5,
                    strategy_status_subject: None,
                    strategy_control_subject: None,
                    strategy_log_dir: None,
                    initial_strategy_mode: Some(StrategyMode::Stopped),
                }),
                prod_strategy_id: 0,
            }
        );
    }

    #[test]
    fn parses_kuru_live_args_after_mode_flag() {
        assert_eq!(
            CliArgs::parse([
                "--config".to_owned(),
                "bot.json".to_owned(),
                "--strategy".to_owned(),
                "strategy.json".to_owned(),
                "--kuru-live".to_owned(),
                "--nats-url".to_owned(),
                "nats://localhost:4223".to_owned(),
                "--max-messages".to_owned(),
                "10".to_owned(),
            ])
            .unwrap(),
            CliArgs {
                config_path: PathBuf::from("bot.json"),
                strategy_path: PathBuf::from("strategy.json"),
                secrets_env_path: None,
                mode: CliMode::KuruLive(ShadowLiveSettings {
                    nats_label: "nats://localhost:4223".to_owned(),
                    nats_addr: "localhost:4223".to_owned(),
                    subjects: Vec::new(),
                    max_messages: Some(10),
                    status_every_messages: 1_000,
                    strategy_status_subject: None,
                    strategy_control_subject: None,
                    strategy_log_dir: None,
                    initial_strategy_mode: Some(StrategyMode::Stopped),
                }),
                prod_strategy_id: 0,
            }
        );
    }

    #[test]
    fn parses_start_running_for_live_mode() {
        assert_eq!(
            CliArgs::parse([
                "--config".to_owned(),
                "bot.json".to_owned(),
                "--strategy".to_owned(),
                "strategy.json".to_owned(),
                "--kuru-live".to_owned(),
                "--start-running".to_owned(),
            ])
            .unwrap(),
            CliArgs {
                config_path: PathBuf::from("bot.json"),
                strategy_path: PathBuf::from("strategy.json"),
                secrets_env_path: None,
                mode: CliMode::KuruLive(ShadowLiveSettings {
                    nats_label: "nats://127.0.0.1:4222".to_owned(),
                    nats_addr: "127.0.0.1:4222".to_owned(),
                    subjects: Vec::new(),
                    max_messages: None,
                    status_every_messages: 1_000,
                    strategy_status_subject: None,
                    strategy_control_subject: None,
                    strategy_log_dir: None,
                    initial_strategy_mode: Some(StrategyMode::Normal),
                }),
                prod_strategy_id: 0,
            }
        );
    }

    #[test]
    fn parses_initial_strategy_mode_for_live_mode() {
        assert_eq!(
            CliArgs::parse([
                "--config".to_owned(),
                "bot.json".to_owned(),
                "--strategy".to_owned(),
                "strategy.json".to_owned(),
                "--shadow-live".to_owned(),
                "--initial-strategy-mode".to_owned(),
                "ReducePosition".to_owned(),
            ])
            .unwrap(),
            CliArgs {
                config_path: PathBuf::from("bot.json"),
                strategy_path: PathBuf::from("strategy.json"),
                secrets_env_path: None,
                mode: CliMode::ShadowLive(ShadowLiveSettings {
                    nats_label: "nats://127.0.0.1:4222".to_owned(),
                    nats_addr: "127.0.0.1:4222".to_owned(),
                    subjects: Vec::new(),
                    max_messages: None,
                    status_every_messages: 1_000,
                    strategy_status_subject: None,
                    strategy_control_subject: None,
                    strategy_log_dir: None,
                    initial_strategy_mode: Some(StrategyMode::ReducePosition),
                }),
                prod_strategy_id: 0,
            }
        );
    }

    #[test]
    fn parses_strategy_secrets_env_path() {
        assert_eq!(
            CliArgs::parse([
                "--config".to_owned(),
                "bot.json".to_owned(),
                "--strategy".to_owned(),
                "strategy.json".to_owned(),
                "--secrets-env".to_owned(),
                "/data/runtime/kuru_xaut0usdc/qty_0p05_edge_2bps/secrets.env".to_owned(),
                "--kuru-live".to_owned(),
            ])
            .unwrap(),
            CliArgs {
                config_path: PathBuf::from("bot.json"),
                strategy_path: PathBuf::from("strategy.json"),
                secrets_env_path: Some(PathBuf::from(
                    "/data/runtime/kuru_xaut0usdc/qty_0p05_edge_2bps/secrets.env"
                )),
                mode: CliMode::KuruLive(ShadowLiveSettings {
                    nats_label: "nats://127.0.0.1:4222".to_owned(),
                    nats_addr: "127.0.0.1:4222".to_owned(),
                    subjects: Vec::new(),
                    max_messages: None,
                    status_every_messages: 1_000,
                    strategy_status_subject: None,
                    strategy_control_subject: None,
                    strategy_log_dir: None,
                    initial_strategy_mode: Some(StrategyMode::Stopped),
                }),
                prod_strategy_id: 0,
            }
        );
    }

    #[test]
    fn read_config_loads_strategy_from_cli_strategy_path() {
        let dir = test_dir("bot-runtime-cli-strategy-path");
        let strategy_path = dir.join("strategy.json");
        let runtime_path = dir.join("runtime.json");
        std::fs::write(&strategy_path, strategy_json()).unwrap();
        std::fs::write(&runtime_path, runtime_config_without_strategy_json()).unwrap();

        let config = read_config(&runtime_path, &strategy_path).unwrap();

        assert_eq!(config.strategy.actors.len(), 1);
        assert_eq!(config.strategy.signals.len(), 1);
    }

    #[test]
    fn read_config_rejects_runtime_strategy_path() {
        let dir = test_dir("bot-runtime-stale-strategy-path");
        let runtime_path = dir.join("runtime.json");
        let strategy_path = dir.join("strategy.json");
        std::fs::write(&runtime_path, runtime_config_with_strategy_path_json()).unwrap();

        let error = read_config(&runtime_path, &strategy_path).unwrap_err();

        assert!(error.to_string().contains("must not contain strategy_path"));
    }

    #[test]
    fn read_config_rejects_inline_strategy() {
        let dir = test_dir("bot-runtime-inline-strategy");
        let runtime_path = dir.join("runtime.json");
        let strategy_path = dir.join("strategy.json");
        std::fs::write(&runtime_path, runtime_config_json()).unwrap();
        std::fs::write(&strategy_path, strategy_json()).unwrap();

        let error = read_config(&runtime_path, &strategy_path).unwrap_err();

        assert!(error.to_string().contains("must not embed strategy"));
    }

    #[test]
    fn strategy_log_dir_defaults_beside_the_post_trade_output() {
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();
        let mut settings = ShadowLiveSettings::default();

        assert_eq!(
            strategy_log_dir(&config, &settings),
            Some(PathBuf::from("target/strategy_log"))
        );

        settings.strategy_log_dir = Some(PathBuf::from("/data/logs/kuru"));
        assert_eq!(
            strategy_log_dir(&config, &settings),
            Some(PathBuf::from("/data/logs/kuru"))
        );

        settings.strategy_log_dir = Some(PathBuf::from(strategy_control::NO_LOG_DIR));
        assert_eq!(strategy_log_dir(&config, &settings), None);
    }

    #[test]
    fn parses_strategy_log_dir_after_mode_flag() {
        let args = CliArgs::parse([
            "--config".to_owned(),
            "bot.json".to_owned(),
            "--strategy".to_owned(),
            "strategy.json".to_owned(),
            "--kuru-live".to_owned(),
            "--strategy-log-dir".to_owned(),
            "/data/logs/kuru".to_owned(),
        ])
        .unwrap();

        let CliMode::KuruLive(settings) = args.mode else {
            panic!("expected kuru-live mode");
        };
        assert_eq!(
            settings.strategy_log_dir,
            Some(PathBuf::from("/data/logs/kuru"))
        );
    }

    #[test]
    fn derives_shadow_subjects_from_strategy_feeds() {
        let config = RuntimeConfig::from_json(runtime_config_json()).unwrap();

        assert_eq!(
            shadow_subjects(&config, &[]).unwrap(),
            vec![
                "md.binance.xautusdtp.default".to_owned(),
                "md.kuru.xaut0usdc.default".to_owned(),
                "md.okx.xauusdtp.default".to_owned(),
            ]
        );
    }

    #[test]
    fn status_line_includes_post_trade_metrics() {
        let mut stats = ShadowLiveStats {
            messages: 10,
            packets: 9,
            action_records: 2,
            ..ShadowLiveStats::default()
        };
        stats
            .last_event_ts_by_instrument
            .insert("KURU.XAUT0USDC".to_owned(), 123);

        let line = stats.status_line(algo_mm_post_trade::AsyncPostTradeMetrics {
            enqueued: 4,
            dropped_full: 1,
            dropped_disconnected: 2,
            write_errors: 3,
        });

        assert!(line.contains("post_trade_enqueued=4"));
        assert!(line.contains("post_trade_dropped_full=1"));
        assert!(line.contains("post_trade_dropped_disconnected=2"));
        assert!(line.contains("post_trade_write_errors=3"));
        assert!(line.contains("last_event_ts=[KURU.XAUT0USDC:123]"));
    }

    #[test]
    fn fatal_live_error_includes_successful_shutdown_summary() {
        let error = live_error_after_shutdown_result(
            CliError::Live("rpc send failed".to_owned()),
            Ok("kuru-live graceful shutdown reason=venue_error open_orders=0".to_owned()),
        );

        assert_eq!(
            error.to_string(),
            "fatal live error: rpc send failed; graceful shutdown completed: kuru-live graceful shutdown reason=venue_error open_orders=0"
        );
    }

    #[test]
    fn fatal_live_error_includes_shutdown_failure() {
        let error = live_error_after_shutdown_result(
            CliError::Live("rpc send failed".to_owned()),
            Err(CliError::Live("cancel failed".to_owned())),
        );

        assert_eq!(
            error.to_string(),
            "fatal live error: rpc send failed; graceful shutdown failed: cancel failed"
        );
    }

    #[test]
    fn shadow_venue_accepts_submits_and_cancels_without_venue_ids() {
        let mut venue = ShadowExecutionVenue::default();
        venue
            .submit(SubmitOrderRequest {
                timestamp: 10,
                client_order_id: "client-1".into(),
                actor_id: "Quoter:q".into(),
                instrument: "KURU.XAUT0USDC".into(),
                side: algo_mm_core::Side::Buy,
                order_type: algo_mm_core::OrderType::Limit,
                time_in_force: algo_mm_core::TimeInForce::Gtc,
                price: 1.0,
                quantity: 2.0,
                post_only: false,
            })
            .unwrap();

        assert_eq!(
            venue.poll(),
            vec![OrderEvent::Accepted {
                timestamp: 10,
                client_order_id: "client-1".into(),
                venue_order_id: "shadow-1".into(),
                transaction_hash: None,
            }]
        );

        venue
            .cancel(CancelOrderRequest {
                timestamp: 11,
                client_order_id: "client-1".into(),
                venue_order_id: None,
                actor_id: "Quoter:q".into(),
                instrument: "KURU.XAUT0USDC".into(),
                side: algo_mm_core::Side::Buy,
            })
            .unwrap();

        assert_eq!(
            venue.poll(),
            vec![OrderEvent::CancelAccepted {
                timestamp: 11,
                client_order_id: "client-1".into(),
                transaction_hash: None,
            }]
        );
    }

    #[derive(Default)]
    struct RecordingKuruClient {
        cancels: Vec<KuruCancelOrderRequest>,
        events: VecDeque<KuruOrderEvent>,
    }

    impl KuruExecutionClient for RecordingKuruClient {
        fn submit_limit(&mut self, _request: KuruLimitOrderRequest) -> Result<(), KuruClientError> {
            Ok(())
        }

        fn submit_ioc(&mut self, _request: KuruIocOrderRequest) -> Result<(), KuruClientError> {
            Ok(())
        }

        fn modify_order(
            &mut self,
            _request: KuruModifyOrderRequest,
        ) -> Result<(), KuruClientError> {
            Ok(())
        }

        fn cancel_order(&mut self, request: KuruCancelOrderRequest) -> Result<(), KuruClientError> {
            self.cancels.push(request);
            Ok(())
        }

        fn poll_events(&mut self) -> Vec<KuruOrderEvent> {
            self.events.drain(..).collect()
        }
    }

    #[test]
    fn kuru_live_safety_venue_expires_cancel_missing_from_local_book() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);

        venue.cancel(cancel_request("client-1", "venue-1")).unwrap();

        assert!(venue.inner.client().cancels.is_empty());
        assert_eq!(
            venue.poll(),
            vec![OrderEvent::Expired {
                timestamp: 10,
                client_order_id: "client-1".into(),
                transaction_hash: None,
            }]
        );
    }

    #[test]
    fn batch_failure_preserves_locally_expired_cancel_timing() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        venue.live_venue_order_ids.insert("venue-2".into());
        let mut invalid = cancel_request("client-2", "venue-2");
        invalid.instrument = "WRONG.INSTRUMENT".into();
        let error = venue
            .send_batch(&[
                OrderRequest::Cancel(cancel_request("client-1", "venue-1")),
                OrderRequest::Cancel(invalid),
            ])
            .unwrap_err();
        assert_eq!(
            error.sent_client_order_ids,
            vec![ClientOrderId::from("client-1")]
        );
        assert!(matches!(
            venue.poll().as_slice(),
            [OrderEvent::Expired { .. }]
        ));
        let timing = venue.poll_action_lifecycle_timestamps();
        assert_eq!(timing.len(), 1);
        assert_eq!(timing[0].client_order_id.as_str(), "client-1");
    }

    #[test]
    fn kuru_live_safety_venue_allows_cancel_after_submit_ack() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        venue
            .inner
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 9,
                client_order_id: "client-1".into(),
                venue_order_id: "venue-1".into(),
                transaction_hash: Some("0xsubmit".to_owned()),
            });

        assert_eq!(
            venue.poll(),
            vec![OrderEvent::Accepted {
                timestamp: 9,
                client_order_id: "client-1".into(),
                venue_order_id: "venue-1".into(),
                transaction_hash: Some("0xsubmit".to_owned()),
            }]
        );
        venue.cancel(cancel_request("client-1", "venue-1")).unwrap();

        assert_eq!(venue.inner.client().cancels.len(), 1);
        assert_eq!(
            venue.inner.client().cancels[0].venue_order_id,
            VenueOrderId::from("venue-1")
        );
    }

    #[test]
    fn kuru_live_safety_venue_removes_orders_from_market_data() {
        let inner = KuruExecutionVenue::new(
            RecordingKuruClient::default(),
            KuruMarket::new("KURU.TEST", "0xmarket"),
        );
        let mut venue = KuruLiveSafetyVenue::new(inner);
        venue
            .inner
            .client_mut()
            .events
            .push_back(KuruOrderEvent::Accepted {
                timestamp: 9,
                client_order_id: "client-1".into(),
                venue_order_id: "venue-1".into(),
                transaction_hash: None,
            });
        venue.poll();

        venue.apply_market_data_packet(&MarketDataPacket::single(
            algo_mm_engine::MarketDataUpdate::kuru_cancel_order(
                "KURU.TEST",
                algo_mm_engine::KuruCancelOrderUpdate {
                    order_book_update: algo_mm_feed::OrderBookUpdate::new(
                        algo_mm_feed::BookUpdate::new(11, algo_mm_core::Side::Buy, 1.0, 1.0, 0.0),
                        "venue-1",
                        0.0,
                    ),
                    order_id: 1,
                    owner: "0xowner".to_owned(),
                    side: algo_mm_core::Side::Buy,
                    price_raw: 1,
                    price: 1.0,
                    size_raw: "0".to_owned(),
                    size: 0.0,
                },
            ),
        ));

        venue.cancel(cancel_request("client-1", "venue-1")).unwrap();

        assert!(venue.inner.client().cancels.is_empty());
        assert_eq!(
            venue.poll(),
            vec![OrderEvent::Expired {
                timestamp: 10,
                client_order_id: "client-1".into(),
                transaction_hash: None,
            }]
        );
    }

    #[test]
    fn batch_rollbacks_do_not_count_or_reset_standalone_cancel_failures() {
        let mut policy = CancelRejectPolicy::default();
        policy.record_applied_order_event(&cancel_rejected("old"));
        for _ in 0..6 {
            let mut event = cancel_rejected("old");
            if let OrderEvent::CancelRejected { reason, .. } = &mut event {
                *reason = CANCEL_BATCH_ROLLBACK_REASON.into();
            }
            policy.record_applied_order_event(&event);
        }
        assert!(policy.take_shutdown_reason().is_none());
        assert!(policy.stop_reason().is_none());
        assert_eq!(policy.counts.get(&ClientOrderId::from("old")), Some(&1));
        policy.record_applied_order_event(&cancel_rejected("old"));
        policy.record_applied_order_event(&cancel_rejected("old"));
        assert!(policy.take_shutdown_reason().is_some());
        for _ in 0..3 {
            policy.record_applied_order_event(&cancel_rejected("old"));
        }
        assert!(policy.stop_reason().is_some());
    }

    #[test]
    fn cancel_reject_policy_escalates_only_applied_rejects() {
        let mut policy = CancelRejectPolicy::default();
        policy.record_cycles(&[order_event_cycle(None)]);
        assert!(policy.take_shutdown_reason().is_none());

        policy.record_cycles(&[order_event_cycle(Some(cancel_rejected("client-1")))]);
        policy.record_cycles(&[order_event_cycle(Some(cancel_rejected("client-1")))]);
        assert!(policy.take_shutdown_reason().is_none());

        policy.record_cycles(&[order_event_cycle(Some(cancel_rejected("client-1")))]);
        assert_eq!(
            policy.take_shutdown_reason(),
            Some("cancel_rejected_threshold client_order_id=client-1 rejects=3".to_owned())
        );
        assert!(policy.stop_reason().is_none());

        policy.record_cycles(&[
            order_event_cycle(Some(cancel_rejected("client-1"))),
            order_event_cycle(Some(cancel_rejected("client-1"))),
            order_event_cycle(Some(cancel_rejected("client-1"))),
        ]);
        assert_eq!(
            policy.stop_reason(),
            Some("cancel_rejected_limit client_order_id=client-1 rejects=6".to_owned())
        );
    }

    #[test]
    fn rejects_missing_mode() {
        let error = CliArgs::parse([
            "--config".to_owned(),
            "bot.json".to_owned(),
            "--strategy".to_owned(),
            "strategy.json".to_owned(),
        ])
        .unwrap_err();

        assert!(error.to_string().contains("choose exactly one mode"));
    }

    #[test]
    fn rejects_missing_strategy_path() {
        let error = CliArgs::parse([
            "--config".to_owned(),
            "bot.json".to_owned(),
            "--validate-only".to_owned(),
        ])
        .unwrap_err();

        assert!(error.to_string().contains("missing --strategy <PATH>"));
    }

    #[test]
    fn rejects_conflicting_modes() {
        let error = CliArgs::parse([
            "--config".to_owned(),
            "bot.json".to_owned(),
            "--validate-only".to_owned(),
            "--dry-run".to_owned(),
        ])
        .unwrap_err();

        assert!(error.to_string().contains("choose only one mode"));
    }

    #[test]
    fn rejects_start_stopped_flag() {
        let error = CliArgs::parse([
            "--config".to_owned(),
            "bot.json".to_owned(),
            "--strategy".to_owned(),
            "strategy.json".to_owned(),
            "--kuru-live".to_owned(),
            "--start-stopped".to_owned(),
        ])
        .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("unknown argument --start-stopped")
        );
    }

    #[test]
    fn rejects_invalid_prod_strategy_id() {
        let error = CliArgs::parse([
            "--config".to_owned(),
            "bot.json".to_owned(),
            "--dry-run".to_owned(),
            "--prod-strategy-id".to_owned(),
            "prod".to_owned(),
        ])
        .unwrap_err();

        assert!(
            error
                .to_string()
                .contains("--prod-strategy-id requires an unsigned integer")
        );
    }

    fn cancel_request(
        client_order_id: impl Into<ClientOrderId>,
        venue_order_id: impl Into<VenueOrderId>,
    ) -> CancelOrderRequest {
        CancelOrderRequest {
            timestamp: 10,
            client_order_id: client_order_id.into(),
            venue_order_id: Some(venue_order_id.into()),
            actor_id: "Quoter:q".into(),
            instrument: "KURU.TEST".into(),
            side: algo_mm_core::Side::Buy,
        }
    }

    fn cancel_rejected(client_order_id: impl Into<ClientOrderId>) -> OrderEvent {
        OrderEvent::CancelRejected {
            timestamp: 10,
            client_order_id: client_order_id.into(),
            reason: "execution reverted".to_owned(),
            transaction_hash: Some("0xcancel".to_owned()),
        }
    }

    fn order_event_cycle(applied_order_event: Option<OrderEvent>) -> StrategyEngineOrderEventCycle {
        StrategyEngineOrderEventCycle {
            response_order_event: applied_order_event.clone(),
            applied_order_event,
            metrics: None,
            response_bbo: None,
            order_intents: Vec::new(),
            order_requests: Vec::new(),
            action_records: Vec::new(),
            fill_record: None,
        }
    }

    fn runtime_config_json() -> &'static str {
        r#"
        {
          "strategy_id": "Strategy:test",
          "venue": {
            "type": "Kuru",
            "instrument": "KURU.XAUT0USDC",
            "tick_size": 0.000001,
            "market_address": "0xmarket",
            "symbol": "XAUT0_USDC"
          },
          "strategy": {
            "actors": [
              {
                "id": "Quoter:q",
                "type": "Quoter",
                "valuation": "Midpoint:fair",
                "instrument": "KURU.XAUT0USDC",
                "quantity": 0.05,
                "max_position": 0.4,
                "baseline_edge_bps": 2,
                "prop_skew_entry": 0.3,
                "prop_skew_exit": 0.15,
                "prop_maintain": 0.1,
                "price_change_mode": "cancel_and_submit"
              }
            ],
            "signals": [
              {
                "id": "Midpoint:fair",
                "type": "Midpoint",
                "instrument": "KURU.XAUT0USDC"
              }
            ],
            "feeds": [
              {"instrument": "KURU.XAUT0USDC"},
              {"instrument": "OKX.XAUUSDTP"},
              {"instrument": "BINANCE.XAUTUSDTP"}
            ],
            "starting_position": 0,
            "pnl_valuation": "Midpoint:fair",
            "pnl_monitor_params": {
              "drawdown_reduce": 500,
              "drawdown_shutdown": 1000
            }
          },
          "post_trade": {
            "jsonl_path": "target/test-post-trade.jsonl"
          }
        }
        "#
    }

    fn runtime_config_with_strategy_path_json() -> &'static str {
        r#"
        {
          "strategy_id": "Strategy:test",
          "venue": {
            "type": "Kuru",
            "instrument": "KURU.XAUT0USDC",
            "tick_size": 0.000001,
            "market_address": "0xmarket",
            "symbol": "XAUT0_USDC"
          },
          "strategy_path": "strategy.json",
          "post_trade": {
            "jsonl_path": "target/test-post-trade.jsonl"
          }
        }
        "#
    }

    fn runtime_config_without_strategy_json() -> &'static str {
        r#"
        {
          "strategy_id": "Strategy:test",
          "venue": {
            "type": "Kuru",
            "instrument": "KURU.XAUT0USDC",
            "tick_size": 0.000001,
            "market_address": "0xmarket",
            "symbol": "XAUT0_USDC"
          },
          "post_trade": {
            "jsonl_path": "target/test-post-trade.jsonl"
          }
        }
        "#
    }

    fn strategy_json() -> &'static str {
        r#"
        {
          "actors": [
            {
              "id": "Quoter:q",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "KURU.XAUT0USDC",
              "quantity": 0.05,
              "max_position": 0.4,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.3,
              "prop_skew_exit": 0.15,
              "prop_maintain": 0.1,
              "price_change_mode": "cancel_and_submit"
            }
          ],
          "signals": [
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "KURU.XAUT0USDC"
            }
          ],
          "feeds": [
            {"instrument": "KURU.XAUT0USDC"},
            {"instrument": "OKX.XAUUSDTP"},
            {"instrument": "BINANCE.XAUTUSDTP"}
          ],
          "starting_position": 0,
          "pnl_valuation": "Midpoint:fair",
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1000
          }
        }
        "#
    }

    fn test_dir(name: &str) -> PathBuf {
        let id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("algo-mm-{name}-{id}"));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }
}
