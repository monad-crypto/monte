use crate::config::ViewerConfig;
use crate::control::send_strategy_control;
use crate::state::{SharedState, SseEvent, sse_event};
use crate::ui::INDEX_HTML;
use anyhow::{Context, Result, bail};
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(15);
const SSE_UPDATE_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) fn serve_http(config: ViewerConfig, shared: SharedState) -> Result<()> {
    let listener = TcpListener::bind(&config.bind_addr)
        .with_context(|| format!("failed to bind {}", config.bind_addr))?;
    let address = listener
        .local_addr()
        .context("failed to read listener address")?;
    println!("market data viewer: http://{address}/");
    for stream in listener.incoming() {
        let stream = stream.context("failed to accept HTTP connection")?;
        let shared = shared.clone();
        let config = config.clone();
        thread::spawn(move || {
            if let Err(error) = handle_http_client(stream, shared, config) {
                eprintln!("market data viewer HTTP error: {error:#}");
            }
        });
    }
    Ok(())
}

fn handle_http_client(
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
        "/" | "/index.html" => send_response(
            &mut stream,
            "200 OK",
            "text/html; charset=utf-8",
            INDEX_HTML.as_bytes(),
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
        "/events" => send_sse(stream, shared, &cors_headers),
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
            body,
        })
    }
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

fn send_sse(mut stream: TcpStream, shared: SharedState, cors_headers: &str) -> Result<()> {
    stream
        .set_nodelay(true)
        .context("failed to disable SSE TCP delay")?;
    write!(
        stream,
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nCache-Control: no-store\r\nConnection: keep-alive\r\nX-Accel-Buffering: no\r\n{cors_headers}\r\n",
    )
    .context("failed to write SSE headers")?;
    stream
        .write_all(sse_event("snapshot", &shared.snapshot()).as_bytes())
        .context("failed to write initial SSE snapshot")?;
    stream
        .flush()
        .context("failed to flush initial SSE snapshot")?;

    let rx = shared.subscribe();
    let mut pending_event: Option<String> = None;
    let mut immediate: Vec<String> = Vec::new();
    let mut last_send = Instant::now()
        .checked_sub(SSE_UPDATE_INTERVAL)
        .unwrap_or_else(Instant::now);
    let mut last_keepalive = Instant::now();
    loop {
        let timeout = if pending_event.is_some() {
            SSE_UPDATE_INTERVAL.saturating_sub(last_send.elapsed())
        } else {
            SSE_KEEPALIVE_INTERVAL.saturating_sub(last_keepalive.elapsed())
        };
        match rx.recv_timeout(timeout) {
            Ok(event) => {
                let mut queue = |event: SseEvent| {
                    if event.coalesce {
                        pending_event = Some(event.payload);
                    } else {
                        immediate.push(event.payload);
                    }
                };
                queue(event);
                while let Ok(event) = rx.try_recv() {
                    queue(event);
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }

        if !immediate.is_empty() {
            for event in immediate.drain(..) {
                stream
                    .write_all(event.as_bytes())
                    .context("failed to write SSE event")?;
            }
            stream.flush().context("failed to flush SSE event")?;
            last_keepalive = Instant::now();
        }

        if pending_event.is_some() && last_send.elapsed() >= SSE_UPDATE_INTERVAL {
            let event = pending_event.take().expect("pending event disappeared");
            stream
                .write_all(event.as_bytes())
                .context("failed to write SSE event")?;
            stream.flush().context("failed to flush SSE event")?;
            let now = Instant::now();
            last_send = now;
            last_keepalive = now;
        } else if pending_event.is_none() && last_keepalive.elapsed() >= SSE_KEEPALIVE_INTERVAL {
            stream
                .write_all(b": keepalive\n\n")
                .context("failed to write SSE keepalive")?;
            stream.flush().context("failed to flush SSE keepalive")?;
            last_keepalive = Instant::now();
        }
    }
    Ok(())
}
