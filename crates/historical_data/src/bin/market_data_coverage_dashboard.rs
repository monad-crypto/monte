use anyhow::{anyhow, bail, Context, Result};
use apache_avro::{types::Value as AvroValue, Reader};
use chrono::{DateTime, SecondsFormat, TimeZone, Utc};
use serde::Serialize;
use std::{
    collections::{BTreeMap, HashMap},
    env,
    fs::{self, File},
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 8765;
const DEFAULT_RANGE_DAYS: i64 = 10;
const THREE_HOURS_NS: i64 = 3 * 60 * 60 * 1_000_000_000;
const DAY_NS: i64 = 24 * 60 * 60 * 1_000_000_000;

fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let args = Args::parse(env::args().skip(1))?;
    let addr = format!("{}:{}", args.host, args.port);
    let listener = TcpListener::bind(&addr).with_context(|| format!("failed to bind {addr}"))?;
    println!(
        "market data coverage dashboard: http://{addr}/\nMARKET_DATA_ROOT={}",
        args.market_data_root.display()
    );

    let labels = InstrumentLabels::load();
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                if let Err(err) = handle_connection(stream, &args.market_data_root, &labels) {
                    eprintln!("request failed: {err:#}");
                }
            }
            Err(err) => eprintln!("connection failed: {err:#}"),
        }
    }
    Ok(())
}

#[derive(Debug)]
struct Args {
    market_data_root: PathBuf,
    host: String,
    port: u16,
}

impl Args {
    fn parse(args: impl IntoIterator<Item = String>) -> Result<Self> {
        let mut market_data_root = env_var_any(&["MARKET_DATA_ROOT", "DATA_DIR"])
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("data"));
        let mut host = DEFAULT_HOST.to_string();
        let mut port = DEFAULT_PORT;
        let mut args = args.into_iter();

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--market-data-root" => {
                    market_data_root = PathBuf::from(required_arg(&mut args, "--market-data-root")?)
                }
                "--host" => host = required_arg(&mut args, "--host")?,
                "--port" => {
                    port = required_arg(&mut args, "--port")?
                        .parse()
                        .context("--port must be an integer")?
                }
                "-h" | "--help" => {
                    println!(
                        "Usage: market_data_coverage_dashboard [--market-data-root PATH] [--host HOST] [--port PORT]"
                    );
                    std::process::exit(0);
                }
                other => bail!("unknown argument {other}"),
            }
        }

        Ok(Self {
            market_data_root,
            host,
            port,
        })
    }
}

fn required_arg(args: &mut impl Iterator<Item = String>, name: &str) -> Result<String> {
    args.next()
        .ok_or_else(|| anyhow!("{name} requires a value"))
}

fn env_var_any(names: &[&str]) -> Option<String> {
    names.iter().find_map(|name| env::var(name).ok())
}

fn handle_connection(
    mut stream: TcpStream,
    market_data_root: &Path,
    labels: &InstrumentLabels,
) -> Result<()> {
    let mut buffer = [0; 8192];
    let n = stream.read(&mut buffer).context("failed to read request")?;
    let request = String::from_utf8_lossy(&buffer[..n]);
    let Some(request_line) = request.lines().next() else {
        return Ok(());
    };
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or("/");

    if method != "GET" {
        return write_response(
            &mut stream,
            405,
            "Method Not Allowed",
            "text/plain; charset=utf-8",
            "only GET is supported",
        );
    }

    let (path, query) = split_target(target);
    match path {
        "/" | "/index.html" => write_response(
            &mut stream,
            200,
            "OK",
            "text/html; charset=utf-8",
            DASHBOARD_HTML,
        ),
        "/api/coverage" => {
            match QueryParams::parse(query).and_then(|params| {
                scan_market_data_root(
                    market_data_root,
                    params.start_ns,
                    params.end_ns,
                    params.mode,
                    labels,
                )
            }) {
                Ok(coverage) => {
                    let body = serde_json::to_string(&coverage)
                        .context("failed to serialize coverage response")?;
                    write_response(
                        &mut stream,
                        200,
                        "OK",
                        "application/json; charset=utf-8",
                        &body,
                    )
                }
                Err(err) => write_response(
                    &mut stream,
                    400,
                    "Bad Request",
                    "text/plain; charset=utf-8",
                    &format!("{err:#}"),
                ),
            }
        }
        _ => write_response(
            &mut stream,
            404,
            "Not Found",
            "text/plain; charset=utf-8",
            "not found",
        ),
    }
}

fn split_target(target: &str) -> (&str, &str) {
    target.split_once('?').unwrap_or((target, ""))
}

fn write_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &str,
) -> Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .context("failed to write response")
}

#[derive(Debug)]
struct QueryParams {
    start_ns: i64,
    end_ns: i64,
    mode: CoverageMode,
}

impl QueryParams {
    fn parse(query: &str) -> Result<Self> {
        let now_ns = now_ns()?;
        let mut start_ns = now_ns.saturating_sub(DEFAULT_RANGE_DAYS * DAY_NS);
        let mut end_ns = now_ns;
        let mut mode = CoverageMode::Window;

        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let key = percent_decode(key)?;
            let value = percent_decode(value)?;
            match key.as_str() {
                "start_ns" => start_ns = value.parse().context("start_ns must be an integer")?,
                "end_ns" => end_ns = value.parse().context("end_ns must be an integer")?,
                "start" => start_ns = parse_time_to_ns(&value).context("invalid start")?,
                "end" => end_ns = parse_time_to_ns(&value).context("invalid end")?,
                "mode" => mode = CoverageMode::parse(&value)?,
                _ => {}
            }
        }

        if start_ns >= end_ns {
            bail!("start must be before end");
        }
        Ok(Self {
            start_ns,
            end_ns,
            mode,
        })
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "lowercase")]
enum CoverageMode {
    Window,
    Records,
}

impl CoverageMode {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "" | "window" | "windows" | "file" | "files" => Ok(Self::Window),
            "record" | "records" | "precise" => Ok(Self::Records),
            other => bail!("unsupported coverage mode {other}"),
        }
    }
}

fn percent_decode(value: &str) -> Result<String> {
    let mut out = Vec::with_capacity(value.len());
    let mut bytes = value.as_bytes().iter().copied();
    while let Some(byte) = bytes.next() {
        match byte {
            b'+' => out.push(b' '),
            b'%' => {
                let hi = bytes
                    .next()
                    .ok_or_else(|| anyhow!("incomplete percent escape"))?;
                let lo = bytes
                    .next()
                    .ok_or_else(|| anyhow!("incomplete percent escape"))?;
                out.push((hex_digit(hi)? << 4) | hex_digit(lo)?);
            }
            other => out.push(other),
        }
    }
    String::from_utf8(out).context("query is not valid UTF-8")
}

fn hex_digit(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => bail!("invalid percent escape"),
    }
}

fn parse_time_to_ns(value: &str) -> Result<i64> {
    let dt = DateTime::parse_from_rfc3339(value)
        .with_context(|| format!("expected RFC3339 timestamp, got {value}"))?;
    Ok(dt.timestamp_nanos_opt().context("timestamp out of range")?)
}

fn now_ns() -> Result<i64> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system time is before Unix epoch")?;
    Ok(i64::try_from(duration.as_nanos()).context("timestamp exceeds i64")?)
}

#[derive(Debug, Serialize)]
struct CoverageResponse {
    market_data_root: String,
    generated_at_ns: i64,
    generated_at: String,
    start_ns: i64,
    end_ns: i64,
    start: String,
    end: String,
    mode: CoverageMode,
    window_policy: String,
    exchange_count: usize,
    instrument_count: usize,
    file_count: usize,
    record_count: usize,
    covered_ns: i64,
    coverage_pct: f64,
    exchanges: Vec<ExchangeCoverage>,
    warnings: Vec<String>,
}

#[derive(Debug, Serialize)]
struct ExchangeCoverage {
    name: String,
    instrument_count: usize,
    file_count: usize,
    record_count: usize,
    covered_ns: i64,
    coverage_pct: f64,
    instruments: Vec<InstrumentCoverage>,
}

#[derive(Debug, Serialize)]
struct InstrumentCoverage {
    id: String,
    raw_id: String,
    file_count: usize,
    record_count: usize,
    covered_ns: i64,
    coverage_pct: f64,
    periods: Vec<Period>,
    streams: Vec<StreamCoverage>,
}

#[derive(Debug, Serialize)]
struct StreamCoverage {
    name: String,
    file_count: usize,
    record_count: usize,
    covered_ns: i64,
    coverage_pct: f64,
    periods: Vec<Period>,
    segments: Vec<Segment>,
}

#[derive(Clone, Debug, Serialize)]
struct Period {
    start_ns: i64,
    end_ns: i64,
    start: String,
    end: String,
}

#[derive(Clone, Debug, Serialize)]
struct Segment {
    start_ns: i64,
    end_ns: i64,
    start: String,
    end: String,
    file: String,
    record_count: usize,
    precise: bool,
}

#[derive(Debug, Default)]
struct CoverageBuilder {
    exchanges: BTreeMap<String, ExchangeBuilder>,
    warnings: Vec<String>,
}

#[derive(Debug, Default)]
struct ExchangeBuilder {
    instruments: BTreeMap<String, InstrumentBuilder>,
}

#[derive(Debug, Default)]
struct InstrumentBuilder {
    raw_id: String,
    streams: BTreeMap<String, StreamBuilder>,
}

#[derive(Debug, Default)]
struct StreamBuilder {
    segments: Vec<SegmentBuilder>,
}

#[derive(Clone, Debug)]
struct SegmentBuilder {
    start_ns: i64,
    end_ns: i64,
    file: String,
    record_count: usize,
    precise: bool,
}

fn scan_market_data_root(
    market_data_root: &Path,
    start_ns: i64,
    end_ns: i64,
    mode: CoverageMode,
    labels: &InstrumentLabels,
) -> Result<CoverageResponse> {
    if !market_data_root.exists() {
        bail!(
            "market data root does not exist: {}",
            market_data_root.display()
        );
    }

    let mut builder = CoverageBuilder::default();
    for path in avro_files(market_data_root)? {
        let Ok(rel_path) = path.strip_prefix(market_data_root) else {
            continue;
        };
        let Some(file_info) = parse_market_data_path(rel_path, labels) else {
            continue;
        };
        let file_fallback_stop_ns = fallback_file_stop_ns(&file_info);
        let file_stop_ns = file_info.file_stop_ns.unwrap_or(file_fallback_stop_ns);
        if file_info.file_start_ns >= end_ns || file_stop_ns <= start_ns {
            continue;
        }

        let data_span = match mode {
            CoverageMode::Window => Some(DataSpan {
                start_ns: file_info.file_start_ns,
                end_ns: file_stop_ns,
                record_count: 0,
                precise: file_info.file_stop_ns.is_some(),
            }),
            CoverageMode::Records => match read_data_span(&path) {
                Ok(Some(span)) => Some(span),
                Ok(None) => None,
                Err(err) => {
                    builder.warnings.push(format!(
                        "using file window for {}: {err:#}",
                        rel_path.display()
                    ));
                    Some(DataSpan {
                        start_ns: file_info.file_start_ns,
                        end_ns: file_stop_ns,
                        record_count: 0,
                        precise: file_info.file_stop_ns.is_some(),
                    })
                }
            },
        };

        let Some(span) = data_span else {
            continue;
        };
        if span.start_ns >= end_ns || span.end_ns <= start_ns {
            continue;
        }

        let start = span.start_ns.max(start_ns);
        let end = span.end_ns.min(end_ns).max(start.saturating_add(1));
        let exchange = builder
            .exchanges
            .entry(file_info.exchange.clone())
            .or_default();
        let instrument = exchange
            .instruments
            .entry(file_info.instrument_id.clone())
            .or_insert_with(|| InstrumentBuilder {
                raw_id: file_info.raw_instrument_id.clone(),
                streams: BTreeMap::new(),
            });
        instrument
            .streams
            .entry(file_info.stream.clone())
            .or_default()
            .segments
            .push(SegmentBuilder {
                start_ns: start,
                end_ns: end,
                file: rel_path.display().to_string(),
                record_count: span.record_count,
                precise: span.precise,
            });
    }

    Ok(builder.finish(
        market_data_root,
        start_ns,
        end_ns,
        now_ns().unwrap_or(end_ns),
        mode,
    ))
}

impl CoverageBuilder {
    fn finish(
        self,
        market_data_root: &Path,
        start_ns: i64,
        end_ns: i64,
        generated_at_ns: i64,
        mode: CoverageMode,
    ) -> CoverageResponse {
        let range_ns = end_ns.saturating_sub(start_ns);
        let mut total_files = 0;
        let mut total_records = 0;
        let mut total_period_builders = Vec::new();
        let exchanges = self
            .exchanges
            .into_iter()
            .map(|(exchange_name, exchange_builder)| {
                let mut exchange_files = 0;
                let mut exchange_records = 0;
                let mut exchange_period_builders = Vec::new();
                let instruments = exchange_builder
                    .instruments
                    .into_iter()
                    .map(|(instrument_id, instrument_builder)| {
                        let mut instrument_files = 0;
                        let mut instrument_records = 0;
                        let mut instrument_period_builders = Vec::new();
                        let streams = instrument_builder
                            .streams
                            .into_iter()
                            .map(|(stream_name, mut stream_builder)| {
                                stream_builder.segments.sort_by_key(|segment| {
                                    (segment.start_ns, segment.end_ns, segment.file.clone())
                                });
                                let stream_period_builders =
                                    merge_segment_builders(&stream_builder.segments);
                                let covered_ns = covered_ns(&stream_period_builders);
                                let file_count = stream_builder.segments.len();
                                let record_count = stream_builder
                                    .segments
                                    .iter()
                                    .map(|segment| segment.record_count)
                                    .sum();
                                instrument_files += file_count;
                                instrument_records += record_count;
                                instrument_period_builders
                                    .extend(stream_period_builders.iter().cloned());
                                StreamCoverage {
                                    name: stream_name,
                                    file_count,
                                    record_count,
                                    covered_ns,
                                    coverage_pct: pct(covered_ns, range_ns),
                                    periods: periods(stream_period_builders),
                                    segments: stream_builder
                                        .segments
                                        .into_iter()
                                        .map(segment)
                                        .collect(),
                                }
                            })
                            .collect::<Vec<_>>();
                        let instrument_period_builders =
                            merge_period_builders(instrument_period_builders);
                        let covered_ns = covered_ns(&instrument_period_builders);
                        exchange_files += instrument_files;
                        exchange_records += instrument_records;
                        exchange_period_builders.extend(instrument_period_builders.iter().cloned());
                        InstrumentCoverage {
                            id: instrument_id,
                            raw_id: instrument_builder.raw_id,
                            file_count: instrument_files,
                            record_count: instrument_records,
                            covered_ns,
                            coverage_pct: pct(covered_ns, range_ns),
                            periods: periods(instrument_period_builders),
                            streams,
                        }
                    })
                    .collect::<Vec<_>>();
                let exchange_period_builders = merge_period_builders(exchange_period_builders);
                let covered_ns = covered_ns(&exchange_period_builders);
                total_files += exchange_files;
                total_records += exchange_records;
                total_period_builders.extend(exchange_period_builders.iter().cloned());
                ExchangeCoverage {
                    name: exchange_name.to_ascii_uppercase(),
                    instrument_count: instruments.len(),
                    file_count: exchange_files,
                    record_count: exchange_records,
                    covered_ns,
                    coverage_pct: pct(covered_ns, range_ns),
                    instruments,
                }
            })
            .collect::<Vec<_>>();

        let total_period_builders = merge_period_builders(total_period_builders);
        let covered_ns = covered_ns(&total_period_builders);
        CoverageResponse {
            market_data_root: market_data_root.display().to_string(),
            generated_at_ns,
            generated_at: ns_to_iso(generated_at_ns),
            start_ns,
            end_ns,
            start: ns_to_iso(start_ns),
            end: ns_to_iso(end_ns),
            mode,
            window_policy: "finalized start_stop filenames; active start-only Kuru files fall back to 3h and CEX files fall back to UTC-day segment end".to_string(),
            exchange_count: exchanges.len(),
            instrument_count: exchanges
                .iter()
                .map(|exchange| exchange.instrument_count)
                .sum(),
            file_count: total_files,
            record_count: total_records,
            covered_ns,
            coverage_pct: pct(covered_ns, range_ns),
            exchanges,
            warnings: self.warnings,
        }
    }
}

fn avro_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in
            fs::read_dir(&dir).with_context(|| format!("failed to read {}", dir.display()))?
        {
            let entry =
                entry.with_context(|| format!("failed to read entry in {}", dir.display()))?;
            let path = entry.path();
            let file_type = entry
                .file_type()
                .with_context(|| format!("failed to inspect {}", path.display()))?;
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file()
                && path
                    .extension()
                    .is_some_and(|extension| extension == "avro")
            {
                files.push(path);
            }
        }
    }
    files.sort();
    Ok(files)
}

#[derive(Clone, Debug)]
struct FileInfo {
    exchange: String,
    instrument_id: String,
    raw_instrument_id: String,
    stream: String,
    file_start_ns: i64,
    file_stop_ns: Option<i64>,
}

fn parse_market_data_path(rel_path: &Path, labels: &InstrumentLabels) -> Option<FileInfo> {
    let parts = rel_path
        .components()
        .filter_map(|component| component.as_os_str().to_str())
        .collect::<Vec<_>>();
    if parts.len() < 6 {
        return None;
    }
    let file_window = parse_avro_file_name(parts.last()?)?;
    let exchange = parts.first()?.to_ascii_lowercase();

    match exchange.as_str() {
        "kuru" if parts.len() >= 7 => {
            let dataset = parts[1].to_ascii_lowercase();
            let raw = parts[2].to_ascii_lowercase();
            let instrument_id = labels
                .kuru
                .get(&raw)
                .cloned()
                .unwrap_or_else(|| format!("KURU.{raw}"));
            Some(FileInfo {
                exchange,
                instrument_id,
                raw_instrument_id: raw,
                stream: dataset,
                file_start_ns: file_window.start_ns,
                file_stop_ns: file_window.stop_ns,
            })
        }
        "coinbase" | "hyperliquid" if parts.len() >= 7 && parts[1] == "events" => {
            let raw = parts[2].to_string();
            let instrument_id = labels
                .lookup_simple(exchange.as_str(), &raw)
                .unwrap_or_else(|| format!("{}.{}", exchange.to_ascii_uppercase(), raw));
            Some(FileInfo {
                exchange,
                instrument_id,
                raw_instrument_id: raw,
                stream: "events".to_string(),
                file_start_ns: file_window.start_ns,
                file_stop_ns: file_window.stop_ns,
            })
        }
        "binance" | "bybit" | "okx" if parts.len() >= 8 && parts[2] == "events" => {
            let category = parts[1].to_ascii_lowercase();
            let raw = parts[3].to_string();
            let instrument_id = labels
                .lookup_category(exchange.as_str(), &category, &raw)
                .unwrap_or_else(|| fallback_category_instrument(&exchange, &category, &raw));
            Some(FileInfo {
                exchange,
                instrument_id,
                raw_instrument_id: format!("{category}/{raw}"),
                stream: format!("{category} events"),
                file_start_ns: file_window.start_ns,
                file_stop_ns: file_window.stop_ns,
            })
        }
        "perpl"
            if parts.len() >= 7 && matches!(parts[1], "order_events" | "orderbook_snapshots") =>
        {
            let dataset = parts[1].to_ascii_lowercase();
            let raw = parts[2].to_string();
            let instrument_id = labels
                .perpl
                .get(&raw)
                .cloned()
                .unwrap_or_else(|| format!("PERPL.{raw}"));
            Some(FileInfo {
                exchange,
                instrument_id,
                raw_instrument_id: raw,
                stream: dataset.replace('_', " "),
                file_start_ns: file_window.start_ns,
                file_stop_ns: file_window.stop_ns,
            })
        }
        _ => parse_unknown_market_data_path(&parts, file_window),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileWindow {
    start_ns: i64,
    stop_ns: Option<i64>,
}

fn parse_avro_file_name(file_name: &str) -> Option<FileWindow> {
    let stem = file_name.strip_suffix(".avro")?;
    let (start, stop) = match stem.split_once('_') {
        Some((start, stop)) => (start, Some(stop)),
        None => (stem, None),
    };
    Some(FileWindow {
        start_ns: start.parse().ok()?,
        stop_ns: stop.map(str::parse).transpose().ok()?,
    })
}

fn parse_unknown_market_data_path(parts: &[&str], file_window: FileWindow) -> Option<FileInfo> {
    let year_index = parts
        .iter()
        .position(|part| part.len() == 4 && part.chars().all(|ch| ch.is_ascii_digit()))?;
    if year_index < 2 {
        return None;
    }
    let exchange = parts.first()?.to_ascii_lowercase();
    let raw = parts.get(year_index.checked_sub(1)?)?.to_string();
    let stream = if year_index > 2 {
        parts[1..year_index - 1].join(" ")
    } else {
        "events".to_string()
    };
    Some(FileInfo {
        instrument_id: format!("{}.{}", exchange.to_ascii_uppercase(), raw),
        raw_instrument_id: raw,
        exchange,
        stream,
        file_start_ns: file_window.start_ns,
        file_stop_ns: file_window.stop_ns,
    })
}

fn fallback_file_stop_ns(file_info: &FileInfo) -> i64 {
    if matches!(file_info.exchange.as_str(), "kuru" | "perpl") {
        return file_info.file_start_ns.saturating_add(THREE_HOURS_NS);
    }
    next_utc_day_start(file_info.file_start_ns)
}

fn next_utc_day_start(timestamp_ns: i64) -> i64 {
    timestamp_ns
        .div_euclid(DAY_NS)
        .saturating_add(1)
        .saturating_mul(DAY_NS)
}

fn fallback_category_instrument(exchange: &str, category: &str, raw: &str) -> String {
    let symbol = match (exchange, category) {
        ("binance", "usdm" | "perp" | "perps" | "linear") => format!("{raw}P"),
        ("bybit", "linear" | "perp" | "perps") => format!("{raw}P"),
        ("okx", "swap" | "perp" | "perps") => {
            let normalized = raw.replace('-', "").replace("SWAP", "");
            format!("{normalized}P")
        }
        ("okx", _) => raw.replace('-', ""),
        _ => raw.to_string(),
    };
    format!("{}.{}", exchange.to_ascii_uppercase(), symbol)
}

#[derive(Debug, Default)]
struct InstrumentLabels {
    simple: HashMap<(String, String), String>,
    category: HashMap<(String, String, String), String>,
    kuru: HashMap<String, String>,
    perpl: HashMap<String, String>,
}

impl InstrumentLabels {
    fn load() -> Self {
        let mut labels = Self::default();
        let config_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("config");
        labels.load_binance_like(
            "binance",
            &config_dir.join("binance-market-data.json"),
            binance_or_bybit_symbol,
        );
        labels.load_binance_like(
            "bybit",
            &config_dir.join("bybit-market-data.json"),
            binance_or_bybit_symbol,
        );
        labels.load_okx(&config_dir.join("okx-market-data.json"));
        labels.load_coinbase(&config_dir.join("coinbase-market-data.json"));
        labels.load_hyperliquid(&config_dir.join("hyperliquid-market-data.json"));
        labels.load_kuru(&config_dir.join("kuru-market-data.json"));
        labels.load_perpl(&config_dir.join("perpl-market-data.json"));
        labels
    }

    fn lookup_simple(&self, exchange: &str, raw: &str) -> Option<String> {
        self.simple
            .get(&(exchange.to_string(), raw.to_ascii_uppercase()))
            .cloned()
    }

    fn lookup_category(&self, exchange: &str, category: &str, raw: &str) -> Option<String> {
        self.category
            .get(&(
                exchange.to_string(),
                category.to_ascii_lowercase(),
                raw.to_ascii_uppercase(),
            ))
            .cloned()
    }

    fn load_binance_like(
        &mut self,
        exchange: &str,
        path: &Path,
        symbol_for_category: fn(&str, &str) -> String,
    ) {
        let Ok(raw) = fs::read_to_string(path) else {
            return;
        };
        let Ok(config) = serde_json::from_str::<CategorySymbolConfig>(&raw) else {
            return;
        };
        for market in config.markets {
            let raw_category = market
                .category
                .unwrap_or_else(|| default_category(exchange).to_string())
                .to_ascii_lowercase();
            let category = normalize_category(exchange, &raw_category);
            let symbol = market
                .symbol
                .unwrap_or_else(|| "MONUSDT".to_string())
                .to_ascii_uppercase();
            let canonical = format!(
                "{}.{}",
                exchange.to_ascii_uppercase(),
                symbol_for_category(&category, &symbol)
            );
            for category in category_aliases(exchange, &category, &raw_category) {
                self.category.insert(
                    (exchange.to_string(), category, symbol.clone()),
                    canonical.clone(),
                );
            }
        }
    }

    fn load_okx(&mut self, path: &Path) {
        let Ok(raw) = fs::read_to_string(path) else {
            return;
        };
        let Ok(config) = serde_json::from_str::<OkxConfig>(&raw) else {
            return;
        };
        for market in config.markets {
            let raw_category = market
                .category
                .unwrap_or_else(|| "swap".to_string())
                .to_ascii_lowercase();
            let category = normalize_category("okx", &raw_category);
            let inst_id = market
                .inst_id
                .or_else(|| {
                    market
                        .symbol
                        .as_ref()
                        .map(|symbol| okx_inst_id_from_symbol(&category, symbol))
                })
                .unwrap_or_else(|| "MON-USDT-SWAP".to_string())
                .to_ascii_uppercase();
            let symbol = market
                .symbol
                .unwrap_or_else(|| okx_symbol_from_inst_id(&inst_id))
                .to_ascii_uppercase();
            let canonical = format!(
                "OKX.{}",
                if category == "swap" {
                    format!("{symbol}P")
                } else {
                    symbol
                }
            );
            for category in category_aliases("okx", &category, &raw_category) {
                self.category.insert(
                    ("okx".to_string(), category, inst_id.clone()),
                    canonical.clone(),
                );
            }
        }
    }

    fn load_coinbase(&mut self, path: &Path) {
        let Ok(raw) = fs::read_to_string(path) else {
            return;
        };
        let Ok(config) = serde_json::from_str::<CoinbaseConfig>(&raw) else {
            return;
        };
        for market in config.markets {
            let product_id = market
                .product_id
                .or_else(|| {
                    market.symbol.as_ref().map(|symbol| {
                        let symbol = symbol.to_ascii_uppercase();
                        if let Some(base) = symbol.strip_suffix("USD") {
                            format!("{base}-USD")
                        } else {
                            symbol
                        }
                    })
                })
                .unwrap_or_else(|| "MON-USD".to_string())
                .to_ascii_uppercase();
            let symbol = market
                .symbol
                .unwrap_or_else(|| product_id.replace('-', ""))
                .to_ascii_uppercase();
            self.simple.insert(
                ("coinbase".to_string(), product_id),
                format!("COINBASE.{symbol}"),
            );
        }
    }

    fn load_hyperliquid(&mut self, path: &Path) {
        let Ok(raw) = fs::read_to_string(path) else {
            return;
        };
        let Ok(config) = serde_json::from_str::<HyperliquidConfig>(&raw) else {
            return;
        };
        for market in config.markets {
            let coin = market
                .coin
                .unwrap_or_else(|| "MON".to_string())
                .to_ascii_uppercase();
            let symbol = market
                .symbol
                .unwrap_or_else(|| coin.clone())
                .to_ascii_uppercase();
            self.simple.insert(
                ("hyperliquid".to_string(), coin),
                format!("HYPERLIQUID.{symbol}"),
            );
        }
    }

    fn load_kuru(&mut self, path: &Path) {
        let Ok(raw) = fs::read_to_string(path) else {
            return;
        };
        let Ok(config) = serde_json::from_str::<KuruConfig>(&raw) else {
            return;
        };
        for market in config.markets {
            self.kuru.insert(
                market.address.to_ascii_lowercase(),
                format!(
                    "KURU.{}",
                    market.symbol.replace('/', "").to_ascii_uppercase()
                ),
            );
        }
    }

    fn load_perpl(&mut self, path: &Path) {
        let Ok(raw) = fs::read_to_string(path) else {
            return;
        };
        let Ok(config) = serde_json::from_str::<PerplConfig>(&raw) else {
            return;
        };
        for market in config.markets {
            let Some(id) = market.id else {
                continue;
            };
            let Some(symbol) = market.symbol else {
                continue;
            };
            self.perpl.insert(
                id.to_string(),
                format!("PERPL.{}", normalize_perpl_symbol(&symbol)),
            );
        }
    }
}

#[derive(serde::Deserialize)]
struct CategorySymbolConfig {
    #[serde(default)]
    markets: Vec<CategorySymbolMarket>,
}

#[derive(serde::Deserialize)]
struct CategorySymbolMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(serde::Deserialize)]
struct OkxConfig {
    #[serde(default)]
    markets: Vec<OkxMarket>,
}

#[derive(serde::Deserialize)]
struct OkxMarket {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    inst_id: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(serde::Deserialize)]
struct CoinbaseConfig {
    #[serde(default)]
    markets: Vec<CoinbaseMarket>,
}

#[derive(serde::Deserialize)]
struct CoinbaseMarket {
    #[serde(default)]
    product_id: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(serde::Deserialize)]
struct HyperliquidConfig {
    #[serde(default)]
    markets: Vec<HyperliquidMarket>,
}

#[derive(serde::Deserialize)]
struct HyperliquidMarket {
    #[serde(default)]
    coin: Option<String>,
    #[serde(default)]
    symbol: Option<String>,
}

#[derive(serde::Deserialize)]
struct KuruConfig {
    #[serde(default)]
    markets: Vec<KuruMarket>,
}

#[derive(serde::Deserialize)]
struct KuruMarket {
    symbol: String,
    address: String,
}

#[derive(serde::Deserialize)]
struct PerplConfig {
    #[serde(default)]
    markets: Vec<PerplMarket>,
}

#[derive(serde::Deserialize)]
struct PerplMarket {
    #[serde(default, alias = "market_id", alias = "marketId")]
    id: Option<u64>,
    #[serde(default)]
    symbol: Option<String>,
}

fn binance_or_bybit_symbol(category: &str, symbol: &str) -> String {
    match category {
        "spot" => symbol.to_string(),
        _ => format!("{symbol}P"),
    }
}

fn default_category(exchange: &str) -> &'static str {
    match exchange {
        "binance" => "usdm",
        "bybit" => "linear",
        _ => "linear",
    }
}

fn normalize_category(exchange: &str, category: &str) -> String {
    match (exchange, category.trim().to_ascii_lowercase().as_str()) {
        (_, "spot") => "spot".to_string(),
        (
            "binance",
            "usdm" | "usd-m" | "linear" | "perp" | "perps" | "perpetual" | "perpetuals",
        ) => "usdm".to_string(),
        ("bybit", "linear" | "perp" | "perps" | "perpetual" | "perpetuals") => "linear".to_string(),
        ("okx", "swap" | "perp" | "perps" | "perpetual" | "perpetuals") => "swap".to_string(),
        (_, other) => other.to_string(),
    }
}

fn category_aliases(exchange: &str, category: &str, raw_category: &str) -> Vec<String> {
    let mut aliases = match (exchange, category) {
        ("binance", "usdm") => vec![
            "usdm",
            "usd-m",
            "linear",
            "perp",
            "perps",
            "perpetual",
            "perpetuals",
        ],
        ("bybit", "linear") => vec!["linear", "perp", "perps", "perpetual", "perpetuals"],
        ("okx", "swap") => vec!["swap", "perp", "perps", "perpetual", "perpetuals"],
        (_, "spot") => vec!["spot"],
        _ => vec![category],
    }
    .into_iter()
    .map(str::to_string)
    .collect::<Vec<_>>();

    let raw_category = raw_category.to_ascii_lowercase();
    if !aliases.iter().any(|alias| alias == &raw_category) {
        aliases.push(raw_category);
    }
    aliases
}

fn okx_inst_id_from_symbol(category: &str, symbol: &str) -> String {
    let symbol = symbol.to_ascii_uppercase();
    let inst_id = if let Some(base) = symbol.strip_suffix("USDT") {
        format!("{base}-USDT")
    } else if let Some(base) = symbol.strip_suffix("USD") {
        format!("{base}-USD")
    } else {
        symbol
    };
    if category == "swap" {
        format!("{inst_id}-SWAP")
    } else {
        inst_id
    }
}

fn okx_symbol_from_inst_id(inst_id: &str) -> String {
    inst_id
        .replace("-SWAP", "")
        .replace("-USDT", "USDT")
        .replace("-USD", "USD")
        .replace('-', "")
}

fn normalize_perpl_symbol(value: &str) -> String {
    value.replace(['/', '-', '_'], "").to_ascii_uppercase()
}

#[derive(Debug)]
struct DataSpan {
    start_ns: i64,
    end_ns: i64,
    record_count: usize,
    precise: bool,
}

fn read_data_span(path: &Path) -> Result<Option<DataSpan>> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let reader =
        Reader::new(file).with_context(|| format!("failed to read Avro {}", path.display()))?;
    let mut min_ts = i64::MAX;
    let mut max_ts = i64::MIN;
    let mut record_count = 0;
    for value in reader {
        let value = value.with_context(|| format!("failed to decode {}", path.display()))?;
        if let Some(timestamp_ns) = timestamp_from_avro_value(&value) {
            min_ts = min_ts.min(timestamp_ns);
            max_ts = max_ts.max(timestamp_ns);
            record_count += 1;
        }
    }
    if record_count == 0 {
        return Ok(None);
    }
    Ok(Some(DataSpan {
        start_ns: min_ts,
        end_ns: max_ts.max(min_ts.saturating_add(1)),
        record_count,
        precise: true,
    }))
}

fn timestamp_from_avro_value(value: &AvroValue) -> Option<i64> {
    let AvroValue::Record(fields) = value else {
        return None;
    };
    fields.iter().find_map(|(name, value)| {
        if matches!(name.as_str(), "timestampNs" | "snapshotTimestampNs") {
            if let AvroValue::Long(value) = value {
                Some(*value)
            } else {
                None
            }
        } else {
            None
        }
    })
}

#[derive(Clone, Debug)]
struct PeriodBuilder {
    start_ns: i64,
    end_ns: i64,
}

fn merge_segment_builders(segments: &[SegmentBuilder]) -> Vec<PeriodBuilder> {
    merge_period_builders(segments.iter().map(|segment| PeriodBuilder {
        start_ns: segment.start_ns,
        end_ns: segment.end_ns,
    }))
}

fn merge_period_builders(periods: impl IntoIterator<Item = PeriodBuilder>) -> Vec<PeriodBuilder> {
    let mut periods = periods.into_iter().collect::<Vec<_>>();
    periods.sort_by_key(|period| (period.start_ns, period.end_ns));
    let mut merged: Vec<PeriodBuilder> = Vec::new();
    for period in periods {
        if period.start_ns >= period.end_ns {
            continue;
        }
        if let Some(last) = merged.last_mut() {
            if period.start_ns <= last.end_ns {
                last.end_ns = last.end_ns.max(period.end_ns);
                continue;
            }
        }
        merged.push(period);
    }
    merged
}

fn covered_ns(periods: &[PeriodBuilder]) -> i64 {
    periods
        .iter()
        .map(|period| period.end_ns.saturating_sub(period.start_ns))
        .sum()
}

fn periods(periods: Vec<PeriodBuilder>) -> Vec<Period> {
    periods
        .into_iter()
        .map(|period| Period {
            start_ns: period.start_ns,
            end_ns: period.end_ns,
            start: ns_to_iso(period.start_ns),
            end: ns_to_iso(period.end_ns),
        })
        .collect()
}

fn segment(segment: SegmentBuilder) -> Segment {
    Segment {
        start_ns: segment.start_ns,
        end_ns: segment.end_ns,
        start: ns_to_iso(segment.start_ns),
        end: ns_to_iso(segment.end_ns),
        file: segment.file,
        record_count: segment.record_count,
        precise: segment.precise,
    }
}

fn pct(numerator: i64, denominator: i64) -> f64 {
    if denominator <= 0 {
        return 0.0;
    }
    ((numerator as f64 / denominator as f64) * 10000.0).round() / 100.0
}

fn ns_to_iso(ns: i64) -> String {
    let secs = ns.div_euclid(1_000_000_000);
    let nanos = ns.rem_euclid(1_000_000_000) as u32;
    Utc.timestamp_opt(secs, nanos)
        .single()
        .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Secs, true))
        .unwrap_or_else(|| ns.to_string())
}

const DASHBOARD_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Market Data Coverage</title>
  <style>
    :root {
      color-scheme: light;
      --bg: #f6f7f8;
      --panel: #ffffff;
      --ink: #17201b;
      --muted: #637067;
      --line: #d9ded9;
      --soft: #edf1ee;
      --accent: #167c80;
      --accent-2: #d59624;
      --accent-3: #9b405b;
      --good: #18875d;
      --gap: #e6ebe7;
      --shadow: 0 8px 28px rgba(22, 32, 27, .08);
    }

    * { box-sizing: border-box; }

    body {
      margin: 0;
      background: var(--bg);
      color: var(--ink);
      font-family: Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
      font-size: 14px;
      letter-spacing: 0;
    }

    button, input, select {
      font: inherit;
    }

    .shell {
      width: min(1440px, calc(100% - 32px));
      margin: 0 auto;
      padding: 22px 0 32px;
    }

    header {
      display: flex;
      align-items: flex-start;
      justify-content: space-between;
      gap: 20px;
      margin-bottom: 18px;
    }

    h1 {
      margin: 0 0 5px;
      font-size: 24px;
      line-height: 1.1;
      font-weight: 720;
      letter-spacing: 0;
    }

    .root {
      max-width: 72vw;
      color: var(--muted);
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
      font-size: 12px;
    }

    .controls {
      display: flex;
      align-items: flex-end;
      justify-content: flex-end;
      gap: 10px;
      flex-wrap: wrap;
    }

    label {
      display: grid;
      gap: 5px;
      color: var(--muted);
      font-size: 11px;
      font-weight: 680;
      text-transform: uppercase;
    }

    input, select {
      height: 34px;
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 0 9px;
      background: var(--panel);
      color: var(--ink);
      min-width: 210px;
    }

    button {
      height: 34px;
      border: 1px solid #126c6f;
      border-radius: 6px;
      background: var(--accent);
      color: white;
      padding: 0 12px;
      cursor: pointer;
      font-weight: 680;
    }

    button:disabled {
      opacity: .6;
      cursor: progress;
    }

    .summary {
      display: grid;
      grid-template-columns: repeat(5, minmax(140px, 1fr));
      gap: 10px;
      margin-bottom: 14px;
    }

    .metric {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      box-shadow: var(--shadow);
      padding: 12px;
      min-height: 76px;
    }

    .metric .label {
      color: var(--muted);
      font-size: 11px;
      font-weight: 720;
      text-transform: uppercase;
    }

    .metric .value {
      margin-top: 8px;
      font-size: 22px;
      font-weight: 760;
      line-height: 1;
    }

    .metric .sub {
      margin-top: 7px;
      color: var(--muted);
      font-size: 12px;
    }

    .panel {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      box-shadow: var(--shadow);
      overflow: hidden;
    }

    .timeline-head {
      display: grid;
      grid-template-columns: 300px 92px 110px 1fr;
      gap: 12px;
      align-items: center;
      padding: 9px 14px;
      background: var(--soft);
      color: var(--muted);
      font-size: 11px;
      font-weight: 760;
      text-transform: uppercase;
      border-bottom: 1px solid var(--line);
    }

    details.exchange {
      border-bottom: 1px solid var(--line);
    }

    details.exchange:last-child {
      border-bottom: 0;
    }

    summary.exchange-title {
      display: grid;
      grid-template-columns: 300px 92px 110px 1fr;
      gap: 12px;
      align-items: center;
      min-height: 46px;
      padding: 0 14px;
      cursor: pointer;
      list-style: none;
      background: #fbfcfb;
    }

    summary.exchange-title::-webkit-details-marker { display: none; }

    .name {
      min-width: 0;
      display: flex;
      align-items: center;
      gap: 9px;
      font-weight: 740;
    }

    .chev {
      display: inline-grid;
      place-items: center;
      width: 20px;
      height: 20px;
      border-radius: 4px;
      background: var(--soft);
      color: var(--muted);
      transition: transform .16s ease;
    }

    details[open] > summary .chev {
      transform: rotate(90deg);
    }

    .count, .pct, .records {
      color: var(--muted);
      font-variant-numeric: tabular-nums;
    }

    .instrument {
      display: grid;
      grid-template-columns: 300px 92px 110px 1fr;
      gap: 12px;
      align-items: start;
      min-height: 58px;
      padding: 10px 14px 11px 34px;
      border-top: 1px solid var(--line);
    }

    .instrument-id {
      min-width: 0;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
      font-size: 12px;
      font-weight: 720;
    }

    .raw-id {
      margin-top: 4px;
      color: var(--muted);
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
      font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
      font-size: 11px;
    }

    .bar-wrap {
      min-width: 180px;
    }

    .bar {
      position: relative;
      width: 100%;
      height: 18px;
      border-radius: 5px;
      background: var(--gap);
      overflow: hidden;
      border: 1px solid #d3dad4;
    }

    .seg {
      position: absolute;
      top: 0;
      height: 100%;
      min-width: 2px;
      background: var(--accent);
      border-right: 1px solid rgba(255, 255, 255, .65);
    }

    .seg.stream-1 { background: var(--accent-2); }
    .seg.stream-2 { background: var(--accent-3); }
    .seg.window { opacity: .55; }

    .periods {
      margin-top: 7px;
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
    }

    .period {
      border: 1px solid var(--line);
      border-radius: 999px;
      padding: 3px 7px;
      color: var(--muted);
      background: #fff;
      font-size: 11px;
      font-variant-numeric: tabular-nums;
      white-space: nowrap;
    }

    details.streams {
      grid-column: 1 / -1;
      margin-top: 8px;
    }

    summary.stream-title {
      cursor: pointer;
      color: var(--muted);
      font-size: 12px;
      font-weight: 700;
      list-style-position: inside;
    }

    .stream-row {
      display: grid;
      grid-template-columns: 190px 84px 1fr;
      gap: 10px;
      align-items: center;
      margin-top: 8px;
      color: var(--muted);
      font-size: 12px;
    }

    .stream-name {
      color: var(--ink);
      font-weight: 700;
      min-width: 0;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }

    .status {
      padding: 22px;
      color: var(--muted);
    }

    .warnings {
      margin-top: 12px;
      border: 1px solid #e4c56d;
      background: #fff9e8;
      border-radius: 8px;
      padding: 10px 12px;
      color: #6b5415;
      font-size: 12px;
    }

    .warnings div + div {
      margin-top: 5px;
    }

    @media (max-width: 980px) {
      header {
        display: block;
      }

      .controls {
        justify-content: flex-start;
        margin-top: 14px;
      }

      .summary {
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }

      .timeline-head {
        display: none;
      }

      summary.exchange-title,
      .instrument {
        grid-template-columns: 1fr;
      }

      .instrument {
        padding-left: 14px;
      }

      .stream-row {
        grid-template-columns: 1fr;
      }
    }

    @media (max-width: 560px) {
      .shell {
        width: min(100% - 20px, 1440px);
      }

      .summary {
        grid-template-columns: 1fr;
      }

      input, select {
        min-width: 100%;
        width: 100%;
      }

      label {
        width: 100%;
      }

      button {
        width: 100%;
      }
    }
  </style>
</head>
<body>
  <div class="shell">
    <header>
      <div>
        <h1>Market Data Coverage</h1>
        <div class="root" id="root">Loading...</div>
      </div>
      <form class="controls" id="controls">
        <label>
          Start
          <input id="start" type="datetime-local" step="1" />
        </label>
        <label>
          End
          <input id="end" type="datetime-local" step="1" />
        </label>
        <label>
          Mode
          <select id="mode">
            <option value="window">File-name spans</option>
            <option value="records">Record spans</option>
          </select>
        </label>
        <button id="refresh" type="submit">Refresh</button>
      </form>
    </header>

    <section class="summary" id="summary"></section>

    <main class="panel">
      <div class="timeline-head">
        <div>Exchange / instrument</div>
        <div>Files</div>
        <div>Coverage</div>
        <div>Periods</div>
      </div>
      <div id="content" class="status">Loading coverage...</div>
    </main>
    <section id="warnings"></section>
  </div>

  <script>
    const startInput = document.getElementById('start');
    const endInput = document.getElementById('end');
    const modeInput = document.getElementById('mode');
    const controls = document.getElementById('controls');
    const refreshButton = document.getElementById('refresh');
    const rootEl = document.getElementById('root');
    const summaryEl = document.getElementById('summary');
    const contentEl = document.getElementById('content');
    const warningsEl = document.getElementById('warnings');

    const nsToMs = ns => Math.floor(ns / 1_000_000);
    const fmt = new Intl.DateTimeFormat(undefined, {
      month: 'short',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      hour12: false,
      timeZoneName: 'short'
    });

    function toLocalInput(date) {
      const pad = value => String(value).padStart(2, '0');
      return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}:${pad(date.getSeconds())}`;
    }

    function fromLocalInput(value) {
      return new Date(value).toISOString();
    }

    function defaultRange() {
      const end = new Date();
      const start = new Date(end.getTime() - 10 * 24 * 60 * 60 * 1000);
      startInput.value = toLocalInput(start);
      endInput.value = toLocalInput(end);
    }

    function humanDuration(ns) {
      const minutes = Math.round(ns / 60_000_000_000);
      if (minutes < 90) return `${minutes}m`;
      const hours = Math.round(minutes / 60);
      if (hours < 48) return `${hours}h`;
      return `${Math.round(hours / 24)}d`;
    }

    function metric(label, value, sub = '') {
      return `<div class="metric"><div class="label">${label}</div><div class="value">${value}</div><div class="sub">${sub}</div></div>`;
    }

    function escapeHtml(value) {
      return String(value).replace(/[&<>"']/g, char => ({
        '&': '&amp;',
        '<': '&lt;',
        '>': '&gt;',
        '"': '&quot;',
        "'": '&#39;'
      }[char]));
    }

    function periodLabel(period) {
      const start = fmt.format(new Date(nsToMs(period.start_ns)));
      const end = fmt.format(new Date(nsToMs(period.end_ns)));
      return `${start} - ${end}`;
    }

    function timeline(periods, startNs, endNs, className = '') {
      const range = Math.max(1, endNs - startNs);
      const segs = periods.map((period, idx) => {
        const left = Math.max(0, ((period.start_ns - startNs) / range) * 100);
        const right = Math.min(100, ((period.end_ns - startNs) / range) * 100);
        const width = Math.max(0.15, right - left);
        return `<span class="seg ${className}" style="left:${left}%;width:${width}%;" title="${periodLabel(period)}"></span>`;
      }).join('');
      return `<div class="bar">${segs}</div>`;
    }

    function periods(periods) {
      if (!periods.length) return '<div class="periods"><span class="period">No data</span></div>';
      return `<div class="periods">${periods.slice(0, 8).map(period => `<span class="period">${periodLabel(period)}</span>`).join('')}${periods.length > 8 ? `<span class="period">+${periods.length - 8}</span>` : ''}</div>`;
    }

    function render(data) {
      rootEl.textContent = data.market_data_root;
      const countedRecords = data.mode === 'records';
      const recordText = countedRecords ? `${data.record_count.toLocaleString()} records` : 'record scan off';
      summaryEl.innerHTML = [
        metric('Exchanges', data.exchange_count, `${data.instrument_count} instruments`),
        metric('Files', data.file_count.toLocaleString(), recordText),
        metric('Coverage', `${data.coverage_pct.toFixed(2)}%`, humanDuration(data.covered_ns)),
        metric('Range', humanDuration(data.end_ns - data.start_ns), `${fmt.format(new Date(nsToMs(data.start_ns)))} - ${fmt.format(new Date(nsToMs(data.end_ns)))}`),
        metric('Mode', data.mode === 'records' ? 'Records' : 'File names', fmt.format(new Date(nsToMs(data.generated_at_ns))))
      ].join('');

      if (!data.exchanges.length) {
        contentEl.className = 'status';
        contentEl.textContent = 'No coverage found for this range.';
      } else {
        contentEl.className = '';
        contentEl.innerHTML = data.exchanges.map(exchange => `
          <details class="exchange" open>
            <summary class="exchange-title">
              <div class="name"><span class="chev">›</span><span>${escapeHtml(exchange.name)}</span></div>
              <div class="count">${exchange.file_count.toLocaleString()} files</div>
              <div class="pct">${exchange.coverage_pct.toFixed(2)}%</div>
              <div class="bar-wrap">${timeline(exchange.instruments.flatMap(i => i.periods), data.start_ns, data.end_ns)}</div>
            </summary>
            ${exchange.instruments.map(instrument => `
              <section class="instrument">
                <div>
                  <div class="instrument-id" title="${escapeHtml(instrument.id)}">${escapeHtml(instrument.id)}</div>
                  <div class="raw-id" title="${escapeHtml(instrument.raw_id)}">${escapeHtml(instrument.raw_id)}</div>
                </div>
                <div class="count">${instrument.file_count.toLocaleString()} files<br>${countedRecords ? `${instrument.record_count.toLocaleString()} records` : 'file names'}</div>
                <div class="pct">${instrument.coverage_pct.toFixed(2)}%</div>
                <div class="bar-wrap">
                  ${timeline(instrument.periods, data.start_ns, data.end_ns)}
                  ${periods(instrument.periods)}
                </div>
                <details class="streams">
                  <summary class="stream-title">Streams</summary>
                  ${instrument.streams.map((stream, idx) => `
                    <div class="stream-row">
                      <div class="stream-name" title="${escapeHtml(stream.name)}">${escapeHtml(stream.name)}</div>
                      <div>${stream.file_count.toLocaleString()} files<br>${countedRecords ? `${stream.record_count.toLocaleString()} records` : `${stream.coverage_pct.toFixed(2)}%`}</div>
                      <div>${timeline(stream.periods, data.start_ns, data.end_ns, `stream-${(idx % 2) + 1}`)}${periods(stream.periods)}</div>
                    </div>
                  `).join('')}
                </details>
              </section>
            `).join('')}
          </details>
        `).join('');
      }

      warningsEl.innerHTML = data.warnings.length
        ? `<div class="warnings">${data.warnings.slice(0, 12).map(warning => `<div>${escapeHtml(warning)}</div>`).join('')}${data.warnings.length > 12 ? `<div>+${data.warnings.length - 12} more warnings</div>` : ''}</div>`
        : '';
    }

    async function loadCoverage() {
      refreshButton.disabled = true;
      contentEl.className = 'status';
      contentEl.textContent = 'Scanning coverage...';
      const params = new URLSearchParams({
        start: fromLocalInput(startInput.value),
        end: fromLocalInput(endInput.value),
        mode: modeInput.value
      });
      try {
        const response = await fetch(`/api/coverage?${params}`);
        if (!response.ok) throw new Error(await response.text());
        render(await response.json());
      } catch (error) {
        contentEl.className = 'status';
        contentEl.textContent = error.message;
      } finally {
        refreshButton.disabled = false;
      }
    }

    controls.addEventListener('submit', event => {
      event.preventDefault();
      loadCoverage();
    });

    defaultRange();
    loadCoverage();
  </script>
</body>
</html>
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_kuru_path_with_configured_label() {
        let labels = InstrumentLabels::load();
        let path = Path::new(
            "kuru/incremental/0x065c9d28e428a0db40191a54d33d5b7c71a9c394/2026/06/03/1780477200000000000_1780485540000000000.avro",
        );
        let info = parse_market_data_path(path, &labels).expect("path parses");
        assert_eq!(info.exchange, "kuru");
        assert_eq!(info.instrument_id, "KURU.MONUSDC");
        assert_eq!(
            info.raw_instrument_id,
            "0x065c9d28e428a0db40191a54d33d5b7c71a9c394"
        );
        assert_eq!(info.stream, "incremental");
        assert_eq!(info.file_start_ns, 1780477200000000000);
        assert_eq!(info.file_stop_ns, Some(1780485540000000000));
    }

    #[test]
    fn parses_category_path_with_canonical_perp_suffix() {
        let labels = InstrumentLabels::load();
        let path = Path::new(
            "binance/usdm/events/MONUSDT/2026/06/04/1780596000000000000_1780603199000000000.avro",
        );
        let info = parse_market_data_path(path, &labels).expect("path parses");
        assert_eq!(info.exchange, "binance");
        assert_eq!(info.instrument_id, "BINANCE.MONUSDTP");
        assert_eq!(info.raw_instrument_id, "usdm/MONUSDT");
        assert_eq!(info.stream, "usdm events");
        assert_eq!(info.file_start_ns, 1780596000000000000);
        assert_eq!(info.file_stop_ns, Some(1780603199000000000));
    }

    #[test]
    fn parses_bybit_spot_and_linear_paths_with_canonical_symbols() {
        let labels = InstrumentLabels::load();
        let spot = Path::new("bybit/spot/events/MONUSDT/2026/06/04/1780574400000000000.avro");
        let spot_info = parse_market_data_path(spot, &labels).expect("spot path parses");
        assert_eq!(spot_info.instrument_id, "BYBIT.MONUSDT");
        assert_eq!(spot_info.raw_instrument_id, "spot/MONUSDT");
        assert_eq!(spot_info.stream, "spot events");

        let linear = Path::new("bybit/linear/events/MONUSDT/2026/06/04/1780574400000000000.avro");
        let linear_info = parse_market_data_path(linear, &labels).expect("linear path parses");
        assert_eq!(linear_info.instrument_id, "BYBIT.MONUSDTP");
        assert_eq!(linear_info.raw_instrument_id, "linear/MONUSDT");
        assert_eq!(linear_info.stream, "linear events");
    }

    #[test]
    fn parses_okx_spot_and_swap_paths_with_canonical_symbols() {
        let labels = InstrumentLabels::load();
        let spot = Path::new("okx/spot/events/MON-USDT/2026/06/04/1780596000000000000.avro");
        let spot_info = parse_market_data_path(spot, &labels).expect("spot path parses");
        assert_eq!(spot_info.instrument_id, "OKX.MONUSDT");
        assert_eq!(spot_info.raw_instrument_id, "spot/MON-USDT");
        assert_eq!(spot_info.stream, "spot events");

        let swap = Path::new("okx/swap/events/MON-USDT-SWAP/2026/06/04/1780596000000000000.avro");
        let swap_info = parse_market_data_path(swap, &labels).expect("swap path parses");
        assert_eq!(swap_info.instrument_id, "OKX.MONUSDTP");
        assert_eq!(swap_info.raw_instrument_id, "swap/MON-USDT-SWAP");
        assert_eq!(swap_info.stream, "swap events");
    }

    #[test]
    fn maps_cex_config_category_aliases() {
        let labels = InstrumentLabels::load();
        assert_eq!(
            labels.lookup_category("binance", "perp", "MONUSDT"),
            Some("BINANCE.MONUSDTP".to_string())
        );
        assert_eq!(
            labels.lookup_category("binance", "usdm", "MONUSDT"),
            Some("BINANCE.MONUSDTP".to_string())
        );
        assert_eq!(
            labels.lookup_category("bybit", "perp", "MONUSDT"),
            Some("BYBIT.MONUSDTP".to_string())
        );
        assert_eq!(
            labels.lookup_category("okx", "perp", "MON-USDT-SWAP"),
            Some("OKX.MONUSDTP".to_string())
        );
    }

    #[test]
    fn parses_legacy_active_start_only_file_name() {
        let labels = InstrumentLabels::load();
        let path = Path::new("coinbase/events/MON-USD/2026/06/04/1780574400000000000.avro");
        let info = parse_market_data_path(path, &labels).expect("path parses");
        assert_eq!(info.instrument_id, "COINBASE.MONUSD");
        assert_eq!(info.file_start_ns, 1780574400000000000);
        assert_eq!(info.file_stop_ns, None);
        assert_eq!(fallback_file_stop_ns(&info), 1780617600000000000);
    }

    #[test]
    fn parses_perpl_market_id_with_configured_symbol() {
        let labels = InstrumentLabels::load();
        let path = Path::new("perpl/order_events/10/2026/06/06/1780704000000000000.avro");
        let info = parse_market_data_path(path, &labels).expect("path parses");
        assert_eq!(info.exchange, "perpl");
        assert_eq!(info.instrument_id, "PERPL.MONAUSDP");
        assert_eq!(info.raw_instrument_id, "10");
        assert_eq!(info.stream, "order events");
        assert_eq!(info.file_start_ns, 1780704000000000000);
        assert_eq!(info.file_stop_ns, None);
        assert_eq!(fallback_file_stop_ns(&info), 1780714800000000000);
    }

    #[test]
    fn parses_perpl_snapshot_stream_with_configured_symbol() {
        let labels = InstrumentLabels::load();
        let path = Path::new(
            "perpl/orderbook_snapshots/1/2026/06/06/1780704000000000000_1780714740000000000.avro",
        );
        let info = parse_market_data_path(path, &labels).expect("path parses");
        assert_eq!(info.instrument_id, "PERPL.BTCAUSDP");
        assert_eq!(info.raw_instrument_id, "1");
        assert_eq!(info.stream, "orderbook snapshots");
        assert_eq!(info.file_stop_ns, Some(1780714740000000000));
    }

    #[test]
    fn skips_noncanonical_avro_sidecar_names() {
        let labels = InstrumentLabels::load();
        let path = Path::new(
            "coinbase/events/MON-USD/2026/06/04/1780574400000000000.startup-test-20260604T134346.avro",
        );
        assert!(parse_market_data_path(path, &labels).is_none());
    }

    #[test]
    fn merges_overlapping_periods() {
        let merged = merge_period_builders([
            PeriodBuilder {
                start_ns: 10,
                end_ns: 20,
            },
            PeriodBuilder {
                start_ns: 20,
                end_ns: 25,
            },
            PeriodBuilder {
                start_ns: 30,
                end_ns: 35,
            },
        ]);
        assert_eq!(merged.len(), 2);
        assert_eq!((merged[0].start_ns, merged[0].end_ns), (10, 25));
        assert_eq!((merged[1].start_ns, merged[1].end_ns), (30, 35));
    }

    #[test]
    fn scans_fixture_market_data() {
        let labels = InstrumentLabels::load();
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join("tests/fixtures/market_data");
        let coverage = scan_market_data_root(
            &root,
            1779750000000000000,
            1780600000000000000,
            CoverageMode::Window,
            &labels,
        )
        .expect("scan succeeds");
        assert_eq!(coverage.exchange_count, 6);
        assert!(coverage.file_count >= 13);
        assert!(coverage
            .exchanges
            .iter()
            .any(|exchange| exchange.name == "KURU"
                && exchange
                    .instruments
                    .iter()
                    .any(|instrument| instrument.id == "KURU.MONUSDC")));
    }
}
