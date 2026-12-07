use crate::config::ViewerConfig;
use crate::control::send_strategy_control;
use crate::state::{SharedState, sse_event};
use crate::ui::{INDEX_HTML, index_html_from_source, with_read_only_tag};
use anyhow::{Context, Result, bail};
use flate2::Compression;
use flate2::write::GzEncoder;
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread;
use std::time::{Duration, Instant};

const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
/// Every snapshot carries the full state, so a client that is sent one per
/// interval still sees the latest books. 5 Hz keeps a ladder readable while
/// bounding the bytes sent over a slow tunnel.
const SSE_UPDATE_INTERVAL: Duration = Duration::from_millis(200);
/// A client that cannot take a write for this long is dropped. It reconnects
/// and starts from a fresh snapshot.
const SSE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
/// zstd compresses each event against everything sent in this window, 2^23 =
/// 8 MB, the most a browser decodes for HTTP (RFC 9659). Unlike gzip's 32 KB,
/// it still reaches the previous snapshot when one grows past 32 KB.
const ZSTD_WINDOW_LOG: u32 = 23;
const ZSTD_LEVEL: i32 = 3;

pub(crate) fn serve_http(config: ViewerConfig, shared: SharedState) -> Result<()> {
    let listener = TcpListener::bind(&config.bind_addr)
        .with_context(|| format!("failed to bind {}", config.bind_addr))?;
    let address = listener
        .local_addr()
        .context("failed to read listener address")?;
    match config.default_query.as_deref() {
        Some(query) => println!("LiveViewer: http://{address}/?{query}"),
        None => println!("LiveViewer: http://{address}/"),
    }
    for stream in listener.incoming() {
        let stream = stream.context("failed to accept HTTP connection")?;
        let shared = shared.clone();
        let config = config.clone();
        thread::spawn(move || {
            if let Err(error) = handle_http_client(stream, shared, config) {
                eprintln!("LiveViewer HTTP error: {error:#}");
            }
        });
    }
    Ok(())
}

pub(crate) fn handle_http_client(
    mut stream: TcpStream,
    shared: SharedState,
    config: ViewerConfig,
) -> Result<()> {
    let request = HttpRequest::read(&stream)?;
    let cors_headers =
        match cors_headers(&config, request.origin.as_deref(), request.host.as_deref()) {
            Ok(headers) => headers,
            Err(_) => {
                return send_response(
                    &mut stream,
                    "403 Forbidden",
                    "text/plain; charset=utf-8",
                    b"forbidden\n",
                );
            }
        };
    if request.method == "OPTIONS" {
        let preflight_headers = format!(
            "{cors_headers}Access-Control-Allow-Methods: GET, POST, OPTIONS\r\nAccess-Control-Allow-Headers: Accept, Content-Type\r\nAccess-Control-Max-Age: 600\r\n"
        );
        return send_response_with_headers(
            &mut stream,
            "204 No Content",
            "text/plain; charset=utf-8",
            b"",
            &preflight_headers,
        );
    }
    if request.method == "POST" {
        return match request.path.as_str() {
            "/strategy-control" if config.read_only => {
                let body = serde_json::to_vec(&serde_json::json!({
                    "accepted": false,
                    "message": "strategy control is disabled: the viewer runs with --read-only",
                }))?;
                send_response_with_headers(
                    &mut stream,
                    "403 Forbidden",
                    "application/json; charset=utf-8",
                    &body,
                    &cors_headers,
                )
            }
            "/strategy-control" => match send_strategy_control(&config, &shared, &request.body) {
                Ok(body) => send_response_with_headers(
                    &mut stream,
                    "200 OK",
                    "application/json; charset=utf-8",
                    &body,
                    &cors_headers,
                ),
                Err(error) => {
                    let body = serde_json::to_vec(&serde_json::json!({
                        "accepted": false,
                        "message": format!("{error:#}"),
                    }))?;
                    send_response_with_headers(
                        &mut stream,
                        "502 Bad Gateway",
                        "application/json; charset=utf-8",
                        &body,
                        &cors_headers,
                    )
                }
            },
            _ => send_response(
                &mut stream,
                "404 Not Found",
                "text/plain; charset=utf-8",
                b"not found\n",
            ),
        };
    }
    if request.method != "GET" {
        return send_response(
            &mut stream,
            "405 Method Not Allowed",
            "text/plain; charset=utf-8",
            b"method not allowed\n",
        );
    }
    match request.path.as_str() {
        "/" | "/index.html"
            if request.query.is_empty() && config.default_query.is_some() =>
        {
            let query = config.default_query.as_deref().unwrap();
            let location = format!("Location: /?{query}\r\n");
            send_response_with_headers(
                &mut stream,
                "302 Found",
                "text/plain; charset=utf-8",
                b"",
                &location,
            )
        }
        "/" | "/index.html" if config.ui_from_source => match index_html_from_source() {
            Ok(page) => send_response(
                &mut stream,
                "200 OK",
                "text/html; charset=utf-8",
                with_read_only_tag(&page, config.read_only).as_bytes(),
            ),
            Err(error) => send_response(
                &mut stream,
                "500 Internal Server Error",
                "text/plain; charset=utf-8",
                format!("{error:#}\n").as_bytes(),
            ),
        },
        "/" | "/index.html" => send_response(
            &mut stream,
            "200 OK",
            "text/html; charset=utf-8",
            with_read_only_tag(&INDEX_HTML, config.read_only).as_bytes(),
        ),
        "/state.json" => {
            let body = serde_json::to_vec(&shared.snapshot())?;
            send_response_with_headers(
                &mut stream,
                "200 OK",
                "application/json; charset=utf-8",
                &body,
                &cors_headers,
            )
        }
        "/strategy-log" => {
            let strategy_id = query_param(&request.query, "strategy_id").unwrap_or_default();
            let body = serde_json::to_vec(&shared.strategy_log(&strategy_id))?;
            send_response_with_headers(
                &mut stream,
                "200 OK",
                "application/json; charset=utf-8",
                &body,
                &cors_headers,
            )
        }
        "/strategy-history" => {
            let strategy_id = query_param(&request.query, "strategy_id").unwrap_or_default();
            let body = serde_json::to_vec(&shared.strategy_history(&strategy_id))?;
            send_response_with_headers(
                &mut stream,
                "200 OK",
                "application/json; charset=utf-8",
                &body,
                &cors_headers,
            )
        }
        "/events" => {
            let raw = query_param(&request.query, "instruments").unwrap_or_default();
            let instruments = ladder_instruments(&raw);
            let _interest = shared.open_ladders(instruments);
            send_sse(stream, shared, &cors_headers, request.stream_encoding)
        }
        "/healthz" => send_response(&mut stream, "200 OK", "text/plain; charset=utf-8", b"ok\n"),
        _ => send_response(
            &mut stream,
            "404 Not Found",
            "text/plain; charset=utf-8",
            b"not found\n",
        ),
    }
}

struct HttpRequest {
    method: String,
    path: String,
    query: String,
    host: Option<String>,
    origin: Option<String>,
    stream_encoding: StreamEncoding,
    body: Vec<u8>,
}

impl HttpRequest {
    fn read(stream: &TcpStream) -> Result<Self> {
        let mut reader = BufReader::new(stream.try_clone()?);
        let mut first_line = String::new();
        reader
            .read_line(&mut first_line)
            .context("failed to read HTTP request line")?;
        if first_line.trim().is_empty() {
            bail!("empty HTTP request");
        }
        let parts = first_line.split_whitespace().collect::<Vec<_>>();
        if parts.len() < 2 {
            bail!("invalid HTTP request line {}", first_line.trim_end());
        }
        let method = parts[0].to_owned();
        let (path, query) = parts[1].split_once('?').unwrap_or((parts[1], ""));
        let (path, query) = (path.to_owned(), query.to_owned());
        let mut host = None;
        let mut origin = None;
        let mut stream_encoding = StreamEncoding::Identity;
        let mut content_length = 0_usize;
        loop {
            let mut line = String::new();
            reader
                .read_line(&mut line)
                .context("failed to read HTTP header")?;
            if line == "\r\n" || line == "\n" || line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.trim_end().split_once(':') {
                if name.eq_ignore_ascii_case("host") {
                    host = Some(value.trim().to_owned());
                } else if name.eq_ignore_ascii_case("origin") {
                    origin = Some(value.trim().to_owned());
                } else if name.eq_ignore_ascii_case("accept-encoding") {
                    stream_encoding = StreamEncoding::negotiate(value);
                } else if name.eq_ignore_ascii_case("content-length") {
                    content_length = value
                        .trim()
                        .parse::<usize>()
                        .context("invalid Content-Length")?;
                }
            }
        }
        if content_length > 64 * 1024 {
            bail!("HTTP request body is too large");
        }
        let mut body = vec![0_u8; content_length];
        if content_length > 0 {
            use std::io::Read;
            reader
                .read_exact(&mut body)
                .context("failed to read HTTP request body")?;
        }
        Ok(Self {
            method,
            path,
            query,
            host,
            origin,
            stream_encoding,
            body,
        })
    }
}

/// How `/events` is compressed: zstd where the browser takes it, as Chrome
/// does, gzip otherwise.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StreamEncoding {
    Zstd,
    Gzip,
    Identity,
}

impl StreamEncoding {
    /// The best encoding an `Accept-Encoding` value allows.
    pub(crate) fn negotiate(accept_encoding: &str) -> Self {
        if accepts_encoding(accept_encoding, "zstd") {
            Self::Zstd
        } else if accepts_encoding(accept_encoding, "gzip") {
            Self::Gzip
        } else {
            Self::Identity
        }
    }

    fn header(self) -> &'static str {
        match self {
            Self::Zstd => "Content-Encoding: zstd\r\n",
            Self::Gzip => "Content-Encoding: gzip\r\n",
            Self::Identity => "",
        }
    }
}

/// Whether an `Accept-Encoding` value allows `coding`: listed, and not with `q=0`.
fn accepts_encoding(value: &str, coding: &str) -> bool {
    value.split(',').any(|entry| {
        let mut params = entry.split(';').map(str::trim);
        params
            .next()
            .is_some_and(|name| name.eq_ignore_ascii_case(coding))
            && !params.any(|param| {
                param
                    .strip_prefix("q=")
                    .and_then(|q| q.parse::<f64>().ok())
                    .is_some_and(|q| q == 0.0)
            })
    })
}

fn send_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
) -> Result<()> {
    send_response_with_headers(stream, status, content_type, body, "")
}

fn send_response_with_headers(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
    extra_headers: &str,
) -> Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n{extra_headers}Content-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .context("failed to write HTTP response headers")?;
    stream
        .write_all(body)
        .context("failed to write HTTP response body")?;
    Ok(())
}

pub(crate) fn cors_headers(
    config: &ViewerConfig,
    origin: Option<&str>,
    host: Option<&str>,
) -> Result<String> {
    let Some(origin) = origin else {
        return Ok(String::new());
    };
    if config
        .allowed_origins
        .iter()
        .any(|allowed| allowed == origin)
        || origin_matches_host(origin, host)
    {
        return Ok(format!(
            "Access-Control-Allow-Origin: {origin}\r\nAccess-Control-Allow-Credentials: true\r\nVary: Origin\r\n"
        ));
    }
    bail!("origin {origin} is not allowed")
}

fn origin_matches_host(origin: &str, host: Option<&str>) -> bool {
    let Some(host) = host else {
        return false;
    };
    origin_authority(origin).is_some_and(|authority| authority.eq_ignore_ascii_case(host.trim()))
}

fn origin_authority(origin: &str) -> Option<&str> {
    let (_, rest) = origin.split_once("://")?;
    let authority = rest.split('/').next().unwrap_or(rest);
    if authority.is_empty() {
        None
    } else {
        Some(authority)
    }
}

/// The first value of `name` in a query string, percent-decoded.
pub(crate) fn query_param(query: &str, name: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        (percent_decode(key) == name).then(|| percent_decode(value))
    })
}

fn percent_decode(value: &str) -> String {
    let hex = |byte: u8| (byte as char).to_digit(16).map(|digit| digit as u8);
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        let escaped = (bytes[index] == b'%')
            .then(|| Some(hex(*bytes.get(index + 1)?)? << 4 | hex(*bytes.get(index + 2)?)?))
            .flatten();
        match (escaped, bytes[index]) {
            (Some(byte), _) => {
                decoded.push(byte);
                index += 3;
                continue;
            }
            (None, b'+') => decoded.push(b' '),
            (None, byte) => decoded.push(byte),
        }
        index += 1;
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

/// The ladders an `/events` request asks for. Malformed names are dropped
/// rather than refusing the stream: EventSource does not retry a non-200
/// response, so one stale name would cost the tab everything else it shows.
pub(crate) fn ladder_instruments(raw: &str) -> BTreeSet<String> {
    let valid = |part: &str| {
        !part.is_empty()
            && part.len() <= 64
            && part
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    };
    // The venue is up to the first dot; a symbol may hold more, as a
    // Hyperliquid builder-dex perp's does (`HYPERLIQUID.XYZ.ANTUSDCP`).
    raw.split(',')
        .filter(|instrument| {
            instrument.split_once('.').is_some_and(|(venue, symbol)| {
                valid(venue) && symbol.len() <= 64 && symbol.split('.').all(valid)
            })
        })
        // Envelopes name instruments in upper case, and a renamed venue by its
        // current name; match them.
        .map(|instrument| algo_mm_core::canonical_id(&instrument.to_ascii_uppercase()).into_owned())
        .take(256)
        .collect()
}

struct ShutdownOnDrop(Option<TcpStream>);

impl Drop for ShutdownOnDrop {
    fn drop(&mut self) {
        if let Some(stream) = &self.0 {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    }
}

fn send_sse(
    mut stream: TcpStream,
    shared: SharedState,
    cors_headers: &str,
    encoding: StreamEncoding,
) -> Result<()> {
    stream
        .set_nodelay(true)
        .context("failed to disable SSE TCP delay")?;
    stream
        .set_write_timeout(Some(SSE_WRITE_TIMEOUT))
        .context("failed to set SSE write timeout")?;
    // Consecutive snapshots differ in a few fields, so one compressed stream
    // over the connection sends each in a small fraction of its size, and a
    // slow tunnel does not queue seconds of them. Each flush ends a block, so
    // an event still reaches the browser whole and at once.
    let content_encoding = encoding.header();
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-store\r\n{content_encoding}Vary: Accept-Encoding\r\nConnection: keep-alive\r\nX-Accel-Buffering: no\r\n{cors_headers}\r\n",
    )
    .context("failed to write SSE headers")?;
    let socket = stream.try_clone().context("failed to clone SSE stream")?;
    let mut body: Box<dyn Write> = match encoding {
        StreamEncoding::Zstd => {
            let mut encoder = zstd::stream::write::Encoder::new(socket, ZSTD_LEVEL)
                .context("failed to start zstd stream")?;
            encoder
                .window_log(ZSTD_WINDOW_LOG)
                .context("failed to set zstd window")?;
            Box::new(encoder)
        }
        StreamEncoding::Gzip => Box::new(GzEncoder::new(socket, Compression::default())),
        StreamEncoding::Identity => Box::new(socket),
    };
    let rx = shared.subscribe();
    // Read before the snapshot so a change in between is sent again, not missed.
    let mut seen = shared.version();
    body.write_all(sse_event("snapshot", &shared.snapshot()).as_bytes())
        .context("failed to write initial SSE snapshot")?;
    body.flush()
        .context("failed to flush initial SSE snapshot")?;

    // EventSource never sends after its request, so the read side ending means
    // the tab is gone. Notice that within an update interval, instead of at the
    // next write, so its ladders are released promptly.
    let closed = Arc::new(AtomicBool::new(false));
    // However this stream ends, wake the reader so its thread exits too.
    let _shutdown = ShutdownOnDrop(stream.try_clone().ok());
    {
        let mut reader = stream.try_clone().context("failed to clone SSE stream")?;
        let closed = closed.clone();
        thread::spawn(move || {
            let mut buffer = [0_u8; 256];
            while matches!(reader.read(&mut buffer), Ok(read) if read > 0) {}
            closed.store(true, Ordering::Relaxed);
        });
    }

    let mut next_snapshot = Instant::now() + SSE_UPDATE_INTERVAL;
    let mut last_keepalive = Instant::now();
    while !closed.load(Ordering::Relaxed) {
        match rx.recv_timeout(next_snapshot.saturating_duration_since(Instant::now())) {
            Ok(event) => {
                body.write_all(event.as_bytes())
                    .context("failed to write SSE event")?;
                while let Ok(event) = rx.try_recv() {
                    body.write_all(event.as_bytes())
                        .context("failed to write SSE event")?;
                }
                body.flush().context("failed to flush SSE event")?;
                last_keepalive = Instant::now();
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }

        let now = Instant::now();
        if now >= next_snapshot {
            next_snapshot = now + SSE_UPDATE_INTERVAL;
            if let Some((version, event)) = shared.snapshot_event_since(seen) {
                body.write_all(event.as_bytes())
                    .context("failed to write SSE event")?;
                body.flush().context("failed to flush SSE event")?;
                seen = version;
                last_keepalive = Instant::now();
                continue;
            }
        }
        if last_keepalive.elapsed() >= SSE_KEEPALIVE_INTERVAL {
            body.write_all(b": keepalive\n\n")
                .context("failed to write SSE keepalive")?;
            body.flush().context("failed to flush SSE keepalive")?;
            last_keepalive = Instant::now();
        }
    }
    Ok(())
}
