use crate::apply::apply_envelope;
use crate::config::ViewerConfig;
use crate::control::apply_control_response_status;
use crate::http::{
    StreamEncoding, cors_headers, handle_http_client, ladder_instruments, query_param,
};
use crate::state::{LOG_EVENT_BACKLOG, SharedState, ViewerStrategy, ViewerStrategyMarkout};
use crate::strategy_history::{HISTORY_CAPACITY, HISTORY_SAMPLE_INTERVAL_NS};
use crate::strategy_log::StrategyLogBatch;
use crate::ui::{INDEX_HTML, index_html_from_source};
use algo_mm_core::InstrumentId;
use algo_mm_engine::MarketDataEngine;
use algo_mm_market_data::live_consume::parse_market_data_envelope;
use algo_mm_signals::{SignalGraph, SignalRegistry};
use serde_json::json;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::mpsc::TryRecvError;
use std::time::Duration;

#[test]
fn applies_delta_through_market_data_engine() {
    let registry = SignalRegistry::with_builtins();
    let signal_graph = SignalGraph::from_configs(&[], &registry).unwrap();
    let mut engine = MarketDataEngine::new(signal_graph, Vec::<InstrumentId>::new());
    let payload = json!({
        "schema_version": 1,
        "feed_id": "COINBASE.MONUSD.default",
        "exchange": "COINBASE",
        "instrument": "MONUSD",
        "channel": "default",
        "event_ts_ns": 1780000000000000000_u64,
        "updates": [{
            "type": "BookDelta",
            "side": "bid",
            "price": 1.25,
            "qty_after": 3.0
        }]
    });
    let envelope = parse_market_data_envelope(payload.to_string().as_bytes())
        .unwrap()
        .unwrap();
    let applied = apply_envelope(envelope, &mut engine, 10).unwrap().unwrap();

    assert_eq!(applied.books.len(), 1);
    assert_eq!(applied.books[0].instrument, "COINBASE.MONUSD");
    assert_eq!(applied.books[0].bids[0].price, 1.25);
    assert_eq!(applied.books[0].bids[0].quantity, 3.0);
    // One delta is not a book: the ladder renders as unseeded until a
    // snapshot arrives.
    assert!(!applied.books[0].valid);
}

#[test]
fn a_snapshot_marks_the_ladder_seeded() {
    let registry = SignalRegistry::with_builtins();
    let signal_graph = SignalGraph::from_configs(&[], &registry).unwrap();
    let mut engine = MarketDataEngine::new(signal_graph, Vec::<InstrumentId>::new());
    let payload = json!({
        "schema_version": 1,
        "feed_id": "COINBASE.MONUSD.default",
        "exchange": "COINBASE",
        "instrument": "MONUSD",
        "channel": "default",
        "event_ts_ns": 1780000000000000000_u64,
        "updates": [{
            "type": "BookSnapshot",
            "bids": [{"price": 1.25, "quantity": 3.0}],
            "asks": [{"price": 1.26, "quantity": 4.0}]
        }]
    });
    let envelope = parse_market_data_envelope(payload.to_string().as_bytes())
        .unwrap()
        .unwrap();
    let applied = apply_envelope(envelope, &mut engine, 10).unwrap().unwrap();

    assert!(applied.books[0].valid);
}

#[test]
fn parses_cli_subjects_and_nats_url() {
    let config = ViewerConfig::from_env_and_args([
        "--bind".to_owned(),
        "0.0.0.0:9000".to_owned(),
        "--nats-url".to_owned(),
        "nats://localhost:4222".to_owned(),
        "--clear-subjects".to_owned(),
        "--subject".to_owned(),
        "md.kuru.monusdc.default".to_owned(),
        "--book-depth".to_owned(),
        "25".to_owned(),
        "--allowed-origin".to_owned(),
        "https://viewer.example.com".to_owned(),
        "--ui-from-source".to_owned(),
        "--read-only".to_owned(),
    ])
    .unwrap();

    assert_eq!(config.bind_addr, "0.0.0.0:9000");
    assert_eq!(config.nats_addr, "localhost:4222");
    assert_eq!(config.subjects, vec!["md.kuru.monusdc.default"]);
    assert_eq!(
        config.strategy_subjects,
        vec!["strategy.*.status", "strategy.*.log"]
    );
    assert_eq!(config.book_depth, 25);
    assert_eq!(config.allowed_origins, vec!["https://viewer.example.com"]);
    assert!(config.ui_from_source);
    assert!(config.read_only);
}

#[test]
fn cors_headers_require_an_allowed_origin() {
    let mut config = ViewerConfig {
        bind_addr: "127.0.0.1:8787".to_owned(),
        nats_addr: "127.0.0.1:4222".to_owned(),
        nats_label: "127.0.0.1:4222".to_owned(),
        subjects: vec!["md.*.*.*".to_owned()],
        strategy_subjects: vec!["strategy.*.status".to_owned()],
        book_depth: 50,
        allowed_origins: Vec::new(),
        ui_from_source: false,
        read_only: false,
        show_help: false,
    };

    assert_eq!(cors_headers(&config, None, None).unwrap(), "");
    assert!(
        cors_headers(
            &config,
            Some("https://viewer.example.com"),
            Some("127.0.0.1:8787")
        )
        .is_err()
    );

    let same_origin = cors_headers(
        &config,
        Some("http://127.0.0.1:8787"),
        Some("127.0.0.1:8787"),
    )
    .unwrap();
    assert!(same_origin.contains("Access-Control-Allow-Origin: http://127.0.0.1:8787"));

    config
        .allowed_origins
        .push("https://viewer.example.com".to_owned());
    let headers = cors_headers(&config, Some("https://viewer.example.com"), None).unwrap();
    assert!(headers.contains("Access-Control-Allow-Origin: https://viewer.example.com"));
    assert!(headers.contains("Access-Control-Allow-Credentials: true"));
    assert!(
        cors_headers(
            &config,
            Some("https://evil.example.com"),
            Some("127.0.0.1:8787")
        )
        .is_err()
    );
}

#[test]
fn ignores_stale_strategy_status_for_same_session() {
    let shared = SharedState::new(test_config());
    shared.apply_strategy(strategy_status("session-1", 10, "Normal"));
    shared.apply_strategy(strategy_status("session-1", 9, "Stopped"));

    let snapshot = shared.snapshot();
    assert_eq!(snapshot.strategies.len(), 1);
    assert_eq!(snapshot.strategies[0].session_id, "session-1");
    assert_eq!(snapshot.strategies[0].sequence, 10);
    assert_eq!(snapshot.strategies[0].mode, "Normal");
}

#[test]
fn accepts_lower_strategy_sequence_for_new_session() {
    let shared = SharedState::new(test_config());
    shared.apply_strategy(strategy_status("session-1", 10, "Normal"));
    shared.apply_strategy(strategy_status("session-2", 1, "Stopped"));

    let snapshot = shared.snapshot();
    assert_eq!(snapshot.strategies.len(), 1);
    assert_eq!(snapshot.strategies[0].session_id, "session-2");
    assert_eq!(snapshot.strategies[0].sequence, 1);
    assert_eq!(snapshot.strategies[0].mode, "Stopped");
}

#[test]
fn applies_strategy_status_from_control_response() {
    let shared = SharedState::new(test_config());
    shared.apply_strategy(strategy_status("session-1", 10, "Normal"));
    let response = serde_json::to_vec(&json!({
        "accepted": true,
        "message": "mode updated",
        "status": strategy_status("session-1", 11, "Stopped"),
    }))
    .unwrap();

    apply_control_response_status(&shared, &response);

    let snapshot = shared.snapshot();
    assert_eq!(snapshot.strategies.len(), 1);
    assert_eq!(snapshot.strategies[0].session_id, "session-1");
    assert_eq!(snapshot.strategies[0].sequence, 11);
    assert_eq!(snapshot.strategies[0].mode, "Stopped");
}

/// Strategies built before the glossary rename, and the log files they wrote,
/// still say `pnl_valuation_valid`.
#[test]
fn reads_strategy_status_sent_with_the_old_pnl_mark_field() {
    let mut status = serde_json::to_value(strategy_status("s", 1, "Normal")).unwrap();
    let fields = status.as_object_mut().unwrap();
    fields.remove("pnl_mark_valid");
    fields.insert("pnl_valuation_valid".to_owned(), json!(false));

    let status: ViewerStrategy = serde_json::from_value(status).unwrap();

    assert!(!status.pnl_mark_valid);
}

#[test]
fn reads_percent_encoded_query_params() {
    let query = "strategy_id=Strategy%3Akuru_mon+a&x=1&bad=%zz%4";
    assert_eq!(
        query_param(query, "strategy_id").as_deref(),
        Some("Strategy:kuru_mon a")
    );
    assert_eq!(query_param(query, "bad").as_deref(), Some("%zz%4"));
    assert_eq!(query_param(query, "missing"), None);
}

#[test]
fn the_page_from_source_matches_the_embedded_page() {
    assert_eq!(index_html_from_source().unwrap(), *INDEX_HTML);
}

#[test]
fn a_read_only_viewer_refuses_strategy_control() {
    let config = ViewerConfig {
        read_only: true,
        ..test_config()
    };
    let body = r#"{"strategy_id":"Strategy:test","command":"set_mode","mode":"Stopped"}"#;
    let response = http_exchange(
        config,
        &format!(
            "POST /strategy-control HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        ),
    );

    assert!(response.starts_with("HTTP/1.1 403 Forbidden\r\n"));
    assert!(response.contains(r#""accepted":false"#));
}

#[test]
fn keeps_strategy_log_lines_for_history_requests() {
    let shared = SharedState::new(test_config());
    let rx = shared.subscribe();
    shared.apply_strategy_log(strategy_log_batch(1));

    let event = rx.try_recv().unwrap();
    assert!(event.starts_with("event: strategy_log\n"));
    let history = shared.strategy_log("Strategy:test");
    assert_eq!(history.lines.len(), 1);
    assert_eq!(history.lines[0].text, "ACK SUB Bid 120 MON @ 0.0341 USDC");
    assert_eq!(
        history.lines[0].transaction_hash.as_deref(),
        Some("0xsubmit")
    );
    assert!(shared.strategy_log("Strategy:other").lines.is_empty());
}

/// A status at `timestamp_ns` carrying `pnl` and a markout per horizon.
fn status_at(
    session_id: &str,
    timestamp_ns: u64,
    pnl: f64,
    markouts: &[(u64, f64)],
) -> ViewerStrategy {
    let mut status = strategy_status(session_id, timestamp_ns, "Normal");
    status.timestamp_ns = timestamp_ns;
    status.pnl = Some(pnl);
    status.markouts = markouts
        .iter()
        .map(|(horizon_seconds, markout_quote)| ViewerStrategyMarkout {
            horizon_seconds: *horizon_seconds,
            markout_quote: *markout_quote,
        })
        .collect();
    status
}

#[test]
fn samples_strategy_history_once_per_interval() {
    let shared = SharedState::new(test_config());
    let step = HISTORY_SAMPLE_INTERVAL_NS;
    let markouts = [(0, -0.5), (1, -0.25)];
    shared.apply_strategy(status_at("run-1", 10 * step, 1.0, &markouts));
    // Statuses arrive every 250ms; only the first in each interval is kept.
    shared.apply_strategy(status_at("run-1", 10 * step + step / 2, 2.0, &markouts));
    shared.apply_strategy(status_at("run-1", 11 * step, 3.0, &[(1, -0.75), (0, -1.0)]));

    let history = shared.strategy_history("Strategy:test");
    assert_eq!(history.session_id, "run-1");
    assert_eq!(history.sample_interval_ms, step / 1_000_000);
    assert_eq!(history.horizons_seconds, [0, 1]);
    let pnls: Vec<_> = history.points.iter().map(|point| point.pnl).collect();
    assert_eq!(pnls, [Some(1.0), Some(3.0)]);
    assert_eq!(
        history.points[1].markouts,
        [Some(-1.0), Some(-0.75)],
        "markouts line up with the horizons, whatever order the status sends"
    );
    assert!(shared.strategy_history("Strategy:other").points.is_empty());
}

/// The chart is of one run: a new session starts it over, and a status from
/// a bot without markouts still charts its PnL.
#[test]
fn a_new_session_starts_strategy_history_over() {
    let shared = SharedState::new(test_config());
    let step = HISTORY_SAMPLE_INTERVAL_NS;
    shared.apply_strategy(status_at("run-1", step, 1.0, &[(1, 0.5)]));
    shared.apply_strategy(status_at("run-1", 2 * step, 2.0, &[(1, 0.5)]));
    shared.apply_strategy(status_at("run-2", 3 * step, -1.0, &[]));

    let history = shared.strategy_history("Strategy:test");
    assert_eq!(history.session_id, "run-2");
    assert!(history.horizons_seconds.is_empty());
    assert_eq!(history.points.len(), 1);
    assert_eq!(history.points[0].pnl, Some(-1.0));
    assert!(history.points[0].markouts.is_empty());
}

/// A run longer than the capacity is kept whole at a coarser grain: one point
/// past it drops every other point, from the first, and doubles the interval.
#[test]
fn a_long_run_coarsens_strategy_history_rather_than_losing_its_start() {
    let shared = SharedState::new(test_config());
    let step = HISTORY_SAMPLE_INTERVAL_NS;
    let count = HISTORY_CAPACITY as u64 + 1;
    for index in 0..count {
        shared.apply_strategy(status_at("run-1", (index + 1) * step, index as f64, &[]));
    }
    let history = shared.strategy_history("Strategy:test");
    assert_eq!(history.points.len(), HISTORY_CAPACITY / 2 + 1);
    assert_eq!(history.sample_interval_ms, 2 * step / 1_000_000);
    assert_eq!(history.points[0].pnl, Some(0.0), "the run's start is kept");
    assert_eq!(history.points[1].pnl, Some(2.0), "every other point is kept");
    assert_eq!(
        history.points.last().unwrap().pnl,
        Some((count - 1) as f64),
        "so is the newest"
    );

    // The next point comes one doubled interval after the newest.
    shared.apply_strategy(status_at("run-1", (count + 1) * step, -1.0, &[]));
    assert_eq!(
        shared.strategy_history("Strategy:test").points.len(),
        HISTORY_CAPACITY / 2 + 1,
        "too soon at the coarser interval"
    );
    shared.apply_strategy(status_at("run-1", (count + 2) * step, -2.0, &[]));
    let history = shared.strategy_history("Strategy:test");
    assert_eq!(history.points.len(), HISTORY_CAPACITY / 2 + 2);
    assert_eq!(history.points.last().unwrap().pnl, Some(-2.0));

    // A new run starts back at the finest interval.
    shared.apply_strategy(status_at("run-2", (count + 3) * step, 0.0, &[]));
    assert_eq!(
        shared.strategy_history("Strategy:test").sample_interval_ms,
        step / 1_000_000
    );
}

#[test]
fn serves_strategy_history() {
    let response = http_exchange(
        test_config(),
        "GET /strategy-history?strategy_id=Strategy%3Atest HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(response.starts_with("HTTP/1.1 200 OK"), "{response}");
    let body = &response[response.find("\r\n\r\n").unwrap() + 4..];
    let history: serde_json::Value = serde_json::from_str(body).unwrap();
    assert_eq!(history["strategy_id"], "Strategy:test");
    assert_eq!(history["capacity"], HISTORY_CAPACITY);
    assert_eq!(history["points"], json!([]));
}

#[test]
fn coalesces_snapshots_into_one_event_per_version() {
    let shared = SharedState::new(test_config());
    let seen = shared.version();
    assert!(shared.snapshot_event_since(seen).is_none());

    for index in 0..100 {
        shared.set_connection("connected", format!("message {index}"));
    }
    let (version, event) = shared.snapshot_event_since(seen).unwrap();
    assert!(event.starts_with("event: status\n"));
    assert!(event.contains("message 99"));
    assert!(!event.contains("message 98"));
    // A second client at the same version shares the serialized event.
    let (_, again) = shared.snapshot_event_since(seen).unwrap();
    assert!(Arc::ptr_eq(&event, &again));
    assert!(shared.snapshot_event_since(version).is_none());

    shared.apply_strategy(strategy_status("session-1", 1, "normal"));
    let (_, event) = shared.snapshot_event_since(version).unwrap();
    assert!(event.starts_with("event: strategies\n"));
}

#[test]
fn drops_a_log_client_that_stops_reading() {
    let shared = SharedState::new(test_config());
    let rx = shared.subscribe();
    for sequence in 1..=LOG_EVENT_BACKLOG as u64 + 10 {
        shared.apply_strategy_log(strategy_log_batch(sequence));
    }

    assert_eq!(rx.try_iter().count(), LOG_EVENT_BACKLOG);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Disconnected));
}

fn strategy_log_batch(sequence: u64) -> StrategyLogBatch {
    serde_json::from_value(json!({
        "schema_version": 1,
        "message_type": "strategy_log",
        "strategy_id": "Strategy:test",
        "session_id": "session-1",
        "sequence": sequence,
        "entries": [{
            "timestamp_ns": 1780000000000000000_u64,
            "kind": "ack",
            "internal_order_id": "c1",
            "instrument": "KURU1.MONUSDC",
            "side": "buy",
            "price": 0.0341,
            "quantity": 120.0,
            "message": null,
            "transaction_hash": "0xsubmit"
        }]
    }))
    .unwrap()
}

/// Sends one raw request through the viewer's HTTP handler and returns the
/// whole response.
fn http_exchange(config: ViewerConfig, request: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (server, _) = listener.accept().unwrap();
    client.write_all(request.as_bytes()).unwrap();
    handle_http_client(server, SharedState::new(config.clone()), config).unwrap();
    let mut response = String::new();
    client.read_to_string(&mut response).unwrap();
    response
}

fn test_config() -> ViewerConfig {
    ViewerConfig {
        bind_addr: "127.0.0.1:8787".to_owned(),
        nats_addr: "127.0.0.1:4222".to_owned(),
        nats_label: "127.0.0.1:4222".to_owned(),
        subjects: vec!["md.*.*.*".to_owned()],
        strategy_subjects: vec!["strategy.*.status".to_owned()],
        book_depth: 50,
        allowed_origins: Vec::new(),
        ui_from_source: false,
        read_only: false,
        show_help: false,
    }
}

fn strategy_status(session_id: &str, sequence: u64, mode: &str) -> ViewerStrategy {
    serde_json::from_value(json!({
        "schema_version": 1,
        "message_type": "strategy_status",
        "strategy_id": "Strategy:test",
        "prod_strategy_id": 1,
        "session_id": session_id,
        "status_subject": "strategy.strategy_test.status",
        "control_subject": "strategy.strategy_test.control",
        "timestamp_ns": 1780000000000000000_u64 + sequence,
        "sequence": sequence,
        "mode": mode,
        "positions": [],
        "pnl": null,
        "high_water_mark": 0.0,
        "drawdown": null,
        "drawdown_reduce": 1000.0,
        "drawdown_shutdown": 2500.0,
        "pnl_mark_valid": true,
        "fair_value": null,
        "actors": [],
        "active_orders": []
    }))
    .unwrap()
}

#[test]
fn a_ladder_stays_requested_for_the_grace_after_its_last_stream_closes() {
    let shared = SharedState::new(test_config()).with_release_grace(Duration::from_millis(300));
    let first = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    // The page reopens its stream to add a ladder; over a tunnel the new
    // request lands after the old stream is gone.
    drop(first);
    assert!(shared.requested_instruments().contains("KURU1.MONUSDC"));
    let reopened =
        shared.open_ladders(["KURU1.MONUSDC".to_owned(), "BINANCE.BTCUSDTP".to_owned()].into());
    std::thread::sleep(Duration::from_millis(400));
    assert_eq!(shared.requested_instruments().len(), 2);
    drop(reopened);
    assert_eq!(shared.requested_instruments().len(), 2);
    std::thread::sleep(Duration::from_millis(400));
    assert!(shared.requested_instruments().is_empty());
}

#[test]
fn ladder_interests_are_shared_across_tabs_and_released_on_drop() {
    let shared = SharedState::new(test_config()).with_release_grace(Duration::ZERO);
    let first = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    let second =
        shared.open_ladders(["KURU1.MONUSDC".to_owned(), "COINBASE.BTCUSD".to_owned()].into());
    assert_eq!(shared.requested_instruments().len(), 2);
    drop(first);
    assert_eq!(shared.requested_instruments().len(), 2);
    drop(second);
    assert!(shared.requested_instruments().is_empty());
}

#[test]
fn streamed_snapshots_leave_out_the_instrument_list() {
    let shared = SharedState::new(test_config());
    shared.note_live_instruments(["KURU2.MONUSDC".to_owned()].into());
    shared.set_connection("connected", "test");
    let (_, event) = shared.snapshot_event_since(0).unwrap();
    assert!(!event.contains("available_instruments"));
}

/// The list is what discovery saw: a client is sent it when it changes, and
/// an instrument unseen for the TTL leaves it.
#[test]
fn live_instruments_are_listed_until_unseen_for_the_ttl() {
    use crate::state::LIVE_INSTRUMENT_TTL;
    use std::time::Instant;
    let shared = SharedState::new(test_config());
    assert!(shared.snapshot().available_instruments.is_empty());
    let rx = shared.subscribe();
    let start = Instant::now();
    let seen = |names: &[&str]| names.iter().map(|name| name.to_string()).collect();

    shared.note_live_instruments_at(seen(&["PERPL.SOLAUSDP", "OKX.BTCUSDTP"]), start);
    assert_eq!(
        shared.snapshot().available_instruments,
        ["OKX.BTCUSDTP", "PERPL.SOLAUSDP"]
    );
    let event = rx.try_recv().unwrap();
    assert!(event.starts_with("event: instruments\n"), "{event}");
    assert!(
        event.contains(r#"{"available_instruments":["OKX.BTCUSDTP","PERPL.SOLAUSDP"]}"#),
        "{event}"
    );

    // Seeing the same instruments again changes nothing a client is sent.
    let later = start + Duration::from_secs(60);
    shared.note_live_instruments_at(seen(&["PERPL.SOLAUSDP"]), later);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));

    // A quiet pass keeps both until the TTL from when each was last seen.
    shared.note_live_instruments_at(seen(&[]), start + LIVE_INSTRUMENT_TTL / 2);
    assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    shared.note_live_instruments_at(seen(&[]), start + LIVE_INSTRUMENT_TTL);
    assert_eq!(shared.snapshot().available_instruments, ["PERPL.SOLAUSDP"]);
    let event = rx.try_recv().unwrap();
    assert!(
        event.contains(r#"{"available_instruments":["PERPL.SOLAUSDP"]}"#),
        "{event}"
    );
    shared.note_live_instruments_at(seen(&[]), later + LIVE_INSTRUMENT_TTL);
    assert!(shared.snapshot().available_instruments.is_empty());
}

/// Discovery reads every configured subject for its window and lists the
/// instrument each envelope names, a heartbeat or a bad payload aside.
#[test]
fn discovery_lists_the_instruments_envelopes_name() {
    use std::io::{BufRead, BufReader};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = test_config();
    config.nats_addr = listener.local_addr().unwrap().to_string();
    let worker = std::thread::spawn(move || {
        crate::nats::discover_live_instruments(&config, Duration::from_millis(500))
    });
    let (mut socket, _) = listener.accept().unwrap();
    socket.write_all(b"INFO {}\r\n").unwrap();
    let mut reader = BufReader::new(socket.try_clone().unwrap());
    let mut read_line = || {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        line.trim().to_owned()
    };
    assert!(read_line().starts_with("CONNECT "));
    assert_eq!(read_line(), "SUB md.*.*.* 1");
    assert_eq!(read_line(), "PING");
    let payloads = [
        json!({"exchange": "KURU", "instrument": "MONUSDC", "updates": []}),
        json!({"exchange": "PERPL", "instrument": "PERPL.SOLAUSDP", "updates": [{"type": "Unknown"}]}),
        json!({"packet_type": "Heartbeat", "exchange": "OKX", "instrument": "OKX.BTCUSDTP"}),
        json!({"exchange": "OKX"}),
        json!({"exchange": "KURU", "instrument": "MONUSDC", "updates": []}),
    ];
    for payload in payloads {
        let payload = payload.to_string();
        write!(
            socket,
            "MSG md.x.y.default 1 {}\r\n{payload}\r\n",
            payload.len()
        )
        .unwrap();
    }
    assert_eq!(
        worker.join().unwrap().unwrap(),
        ["KURU1.MONUSDC".to_owned(), "PERPL.SOLAUSDP".to_owned()].into()
    );
}

#[test]
fn subscription_status_names_ladders_the_subjects_exclude() {
    use crate::nats::subscription_message;
    let ladders = [
        ("COINBASE.BTCUSD".to_owned(), vec![]),
        (
            "KURU1.MONUSDC".to_owned(),
            vec!["md.kuru.monusdc.default".to_owned()],
        ),
    ]
    .into();
    assert_eq!(
        subscription_message(&ladders, &["COINBASE.BTCUSD".to_owned()].into()),
        "waiting for data on 1 ladders; not allowed by --subject: COINBASE.BTCUSD"
    );
    assert_eq!(
        subscription_message(&Default::default(), &Default::default()),
        "waiting for open ladders"
    );
}

#[test]
fn ladder_subjects_intersect_config_without_broad_subscriptions() {
    use crate::nats::ladder_subjects;
    // One channel only: a wildcard would also bring in an on-chain venue's
    // `proposed` channel and apply every update to the book twice.
    assert_eq!(
        ladder_subjects("KURU1.MONUSDC", &["md.*.*.*".into()]),
        vec!["md.kuru.monusdc.default"]
    );
    assert_eq!(
        ladder_subjects("KURU2.MONUSDC", &["md.kuru2.monusdc.proposed".into()]),
        vec!["md.kuru2.monusdc.proposed"],
        "a configuration naming only proposed gets proposed"
    );
    assert_eq!(
        ladder_subjects(
            "KURU2.MONUSDC",
            &["md.kuru2.*.proposed".into(), "md.kuru2.*.default".into()]
        ),
        vec!["md.kuru2.monusdc.default"]
    );
    assert!(ladder_subjects("COINBASE.BTCUSD", &["md.kuru.*.*".into()]).is_empty());
    assert_eq!(
        ladder_subjects("KURU1.MONUSDC", &["md.kuru.monusdc.default".into()]),
        vec!["md.kuru.monusdc.default"]
    );
    assert_eq!(
        ladder_subjects(
            "KURU1.MONUSDC",
            &["md.>".into(), "md.kuru.*.default".into()]
        ),
        vec!["md.kuru.monusdc.default"]
    );
    assert!(ladder_subjects("KURU1.MONUSDC", &["strategy.>".into()]).is_empty());
}

#[test]
fn idle_nats_connection_tracks_ladders_and_reseeds_reopened_books() {
    use std::io::{BufRead, BufReader};
    use std::time::{Duration, Instant};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = test_config();
    config.nats_addr = listener.local_addr().unwrap().to_string();
    let shared = SharedState::new(config.clone()).with_release_grace(Duration::ZERO);
    let worker_state = shared.clone();
    let worker = std::thread::spawn(move || crate::nats::run_nats_once(&config, &worker_state));
    let (mut socket, _) = listener.accept().unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    socket.write_all(b"INFO {}\r\n").unwrap();
    let mut reader = BufReader::new(socket.try_clone().unwrap());
    let read_line = |reader: &mut BufReader<TcpStream>| {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        line.trim().to_owned()
    };
    assert!(read_line(&mut reader).starts_with("CONNECT "));
    // No SUB before a browser asks for a ladder.
    assert_eq!(read_line(&mut reader), "PING");
    let first = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    assert_eq!(read_line(&mut reader), "SUB md.kuru.monusdc.default 1");
    let second = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    drop(first);
    // PING/PONG makes any unintended UNSUB visible before PONG.
    socket.write_all(b"PING\r\n").unwrap();
    assert_eq!(read_line(&mut reader), "PONG");

    let publish = |socket: &mut TcpStream, snapshot: bool, sid: u64| {
        let updates = if snapshot {
            json!([{"type":"BookSnapshot", "bids":[{"price":1.0,"quantity":2.0}], "asks":[]}])
        } else {
            json!([{"type":"BookDelta", "side":"bid", "price":1.1,"qty_after":3.0}])
        };
        let payload = json!({"schema_version":1, "feed_id":"KURU1.MONUSDC.default", "exchange":"KURU", "instrument":"MONUSDC", "channel":"default", "updates":updates}).to_string();
        write!(
            socket,
            "MSG md.kuru.monusdc.default {sid} {}\r\n{payload}\r\n",
            payload.len()
        )
        .unwrap();
    };
    let wait_for_book = |valid: bool| {
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let books = shared.snapshot().books;
            if let Some(book) = books.first() {
                assert_eq!(book.valid, valid);
                return;
            }
            assert!(Instant::now() < deadline, "book was not received");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    publish(&mut socket, true, 1);
    wait_for_book(true);
    drop(second);
    assert_eq!(read_line(&mut reader), "UNSUB 1");
    // Wait until the same subscription update has also removed the cached book.
    let deadline = Instant::now() + Duration::from_secs(3);
    while !shared.snapshot().books.is_empty() {
        assert!(Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    let reopened = shared.open_ladders(["KURU1.MONUSDC".to_owned()].into());
    assert_eq!(read_line(&mut reader), "SUB md.kuru.monusdc.default 2");
    publish(&mut socket, true, 1); // queued data from the closed subscription
    publish(&mut socket, false, 2);
    wait_for_book(false);
    drop(reopened);
    assert_eq!(read_line(&mut reader), "UNSUB 2");
    socket.shutdown(std::net::Shutdown::Both).unwrap();
    assert!(worker.join().unwrap().is_err());
}

#[test]
fn events_drop_malformed_instruments_and_keep_the_rest() {
    // A wildcard, a name without a venue, and an empty part never subscribe,
    // but the valid ladders beside them still do. A symbol may hold a dot, as
    // a Hyperliquid builder-dex perp's does.
    assert_eq!(
        ladder_instruments(
            "KURU.*,BTC,,KURU..USDC,KURU1.MON.,kuru.monusdc,COINBASE.BTC-USD,\
             hyperliquid.xyz.antusdcp"
        ),
        [
            "COINBASE.BTC-USD".to_owned(),
            "HYPERLIQUID.XYZ.ANTUSDCP".to_owned(),
            "KURU1.MONUSDC".to_owned()
        ]
        .into()
    );
    assert_eq!(ladder_instruments(&vec!["A.B"; 300].join(",")).len(), 1);
}

#[test]
fn closing_event_connection_releases_its_ladders() {
    use std::time::{Duration, Instant};
    let config = test_config();
    let shared = SharedState::new(config.clone()).with_release_grace(Duration::ZERO);
    let worker_state = shared.clone();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        handle_http_client(stream, worker_state, config)
    });
    let mut socket = TcpStream::connect(address).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    socket
        .write_all(b"GET /events?instruments=KURU1.MONUSDC HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    let mut received = [0; 4096];
    assert!(socket.read(&mut received).unwrap() > 0);
    assert!(shared.requested_instruments().contains("KURU1.MONUSDC"));
    socket.shutdown(std::net::Shutdown::Both).unwrap();
    drop(socket);
    // Released by noticing the close, well before the next keepalive write.
    let deadline = Instant::now() + Duration::from_secs(1);
    while !shared.requested_instruments().is_empty() {
        assert!(
            Instant::now() < deadline,
            "disconnected browser kept its ladders"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    // Whether a write raced the close and failed does not matter here.
    let _ = worker.join().unwrap();
}

/// Opens `/events` on a fresh handler and reads the response headers.
fn open_event_stream(
    accept_encoding: Option<&str>,
) -> (
    std::io::BufReader<TcpStream>,
    String,
    std::thread::JoinHandle<anyhow::Result<()>>,
) {
    use std::io::BufRead;
    let config = test_config();
    let shared = SharedState::new(config.clone());
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let worker = std::thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        handle_http_client(stream, shared, config)
    });
    let mut socket = TcpStream::connect(address).unwrap();
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(3)))
        .unwrap();
    let encoding = accept_encoding
        .map(|value| format!("Accept-Encoding: {value}\r\n"))
        .unwrap_or_default();
    write!(
        socket,
        "GET /events?instruments=KURU1.MONUSDC HTTP/1.1\r\nHost: localhost\r\n{encoding}\r\n"
    )
    .unwrap();
    let mut reader = std::io::BufReader::new(socket);
    let mut headers = String::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        if line == "\r\n" {
            break;
        }
        headers.push_str(&line);
    }
    (reader, headers, worker)
}

/// Reads up to the end of the first SSE event of a plain stream.
fn read_first_event(mut body: impl Read) -> String {
    let mut event = Vec::new();
    let mut byte = [0_u8; 1];
    while !event.ends_with(b"\n\n") {
        body.read_exact(&mut byte).unwrap();
        event.push(byte[0]);
    }
    String::from_utf8(event).unwrap()
}

/// Reads a compressed stream until the bytes so far decode to a whole first
/// event. The stream never ends, so this decodes what has arrived, as a
/// browser does: the initial snapshot must decode from the flushed bytes alone.
fn read_first_compressed_event(
    reader: &mut impl Read,
    decode: impl Fn(&[u8], &mut Vec<u8>),
) -> String {
    let mut compressed = Vec::new();
    loop {
        let mut chunk = [0_u8; 4096];
        let read = reader.read(&mut chunk).unwrap();
        assert!(read > 0, "stream closed before the first event");
        compressed.extend_from_slice(&chunk[..read]);
        let mut decoded = Vec::new();
        decode(&compressed, &mut decoded);
        if let Some(end) = decoded.windows(2).position(|window| window == b"\n\n") {
            return String::from_utf8(decoded[..end + 2].to_vec()).unwrap();
        }
    }
}

#[test]
fn event_stream_is_zstd_when_the_browser_accepts_it() {
    let (mut reader, headers, worker) = open_event_stream(Some("gzip, deflate, br, zstd"));
    assert!(headers.contains("Content-Encoding: zstd\r\n"), "{headers}");
    let event = read_first_compressed_event(&mut reader, |compressed, decoded| {
        // An unfinished frame errors after yielding what it decoded.
        let mut decoder = zstd::stream::read::Decoder::new(compressed).unwrap();
        let _ = decoder.read_to_end(decoded);
    });
    assert!(event.starts_with("event: snapshot\ndata: {"), "{event}");
    drop(reader);
    // Whether a write raced the close and failed does not matter here.
    let _ = worker.join().unwrap();
}

#[test]
fn event_stream_is_gzipped_when_the_browser_accepts_gzip_but_not_zstd() {
    let (mut reader, headers, worker) = open_event_stream(Some("gzip, deflate, br"));
    assert!(headers.contains("Content-Encoding: gzip\r\n"), "{headers}");
    let event = read_first_compressed_event(&mut reader, |compressed, decoded| {
        let _ = flate2::read::GzDecoder::new(compressed).read_to_end(decoded);
    });
    assert!(event.starts_with("event: snapshot\ndata: {"), "{event}");
    drop(reader);
    let _ = worker.join().unwrap();
}

#[test]
fn event_stream_is_plain_without_a_supported_accept_encoding() {
    for accept_encoding in [None, Some("br"), Some("gzip;q=0, zstd;q=0, br")] {
        let (reader, headers, worker) = open_event_stream(accept_encoding);
        assert!(!headers.contains("Content-Encoding"), "{headers}");
        let mut reader = reader;
        let event = read_first_event(&mut reader);
        assert!(event.starts_with("event: snapshot\ndata: {"), "{event}");
        drop(reader);
        let _ = worker.join().unwrap();
    }
}

#[test]
fn negotiates_the_event_stream_encoding() {
    use StreamEncoding::{Gzip, Identity, Zstd};
    assert_eq!(StreamEncoding::negotiate("gzip, deflate, br, zstd"), Zstd);
    assert_eq!(StreamEncoding::negotiate("ZSTD"), Zstd);
    assert_eq!(StreamEncoding::negotiate("deflate, GZIP;q=0.5, br"), Gzip);
    assert_eq!(StreamEncoding::negotiate("zstd;q=0, gzip"), Gzip);
    assert_eq!(StreamEncoding::negotiate("gzip;q=0"), Identity);
    assert_eq!(StreamEncoding::negotiate("br, x-gzip"), Identity);
}

#[test]
fn nats_idle_timeout_preserves_partial_protocol_lines() {
    use algo_mm_market_data::live_consume::NatsClient;
    use std::io::{BufRead, BufReader};
    use std::time::Duration;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
        }
        socket.write_all(b"MSG md.kuru.").unwrap();
        rx.recv().unwrap();
        socket.write_all(b"monusdc.default 1 2\r\n{}\r\n").unwrap();
    });
    let mut client = NatsClient::connect(&address, "test", &[]).unwrap();
    assert!(
        client
            .next_message_timeout(Duration::from_millis(100))
            .unwrap()
            .is_none()
    );
    tx.send(()).unwrap();
    let message = client
        .next_message_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    assert_eq!(message.subject, "md.kuru.monusdc.default");
    assert_eq!(message.payload, b"{}");
    server.join().unwrap();
}

#[test]
fn nats_reports_pending_data_without_blocking() {
    use algo_mm_market_data::live_consume::NatsClient;
    use std::io::{BufRead, BufReader};
    use std::time::{Duration, Instant};
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
        }
        rx.recv().unwrap();
        socket
            .write_all(b"MSG md.kuru.monusdc.default 1 2\r\n{}\r\n")
            .unwrap();
        rx.recv().unwrap();
    });
    let mut client = NatsClient::connect(&address, "test", &[]).unwrap();

    let started = Instant::now();
    assert!(!client.has_pending_data().unwrap());
    assert!(
        started.elapsed() < Duration::from_millis(50),
        "never blocks"
    );

    tx.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while !client.has_pending_data().unwrap() {
        assert!(Instant::now() < deadline, "the message shows as pending");
    }
    let message = client
        .next_message_timeout(Duration::from_secs(3))
        .unwrap()
        .unwrap();
    assert_eq!(message.payload, b"{}");
    assert!(!client.has_pending_data().unwrap());
    // The check leaves the socket blocking: a read still waits out its
    // idle timeout rather than returning at once.
    let started = Instant::now();
    assert!(
        client
            .next_message_timeout(Duration::from_millis(50))
            .unwrap()
            .is_none()
    );
    assert!(started.elapsed() >= Duration::from_millis(40));
    tx.send(()).unwrap();
    server.join().unwrap();
}

#[test]
fn nats_idle_timeout_waits_for_a_payload_split_across_reads() {
    use algo_mm_market_data::live_consume::NatsClient;
    use std::io::{BufRead, BufReader};
    use std::time::Duration;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
        }
        socket
            .write_all(b"MSG md.kuru.monusdc.default 1 4\r\n{\"")
            .unwrap();
        // Longer than the idle timeout, as over a slow tunnel.
        std::thread::sleep(Duration::from_millis(300));
        socket.write_all(b"\"}\r\n").unwrap();
    });
    let mut client = NatsClient::connect(&address, "test", &[]).unwrap();
    let message = loop {
        if let Some(message) = client
            .next_message_timeout(Duration::from_millis(100))
            .unwrap()
        {
            break message;
        }
    };
    assert_eq!(message.subject, "md.kuru.monusdc.default");
    assert_eq!(message.payload, b"{\"\"}");
    server.join().unwrap();
}

#[test]
fn a_payload_that_never_lands_fails_at_the_payload_read_timeout() {
    use algo_mm_market_data::live_consume::NatsClient;
    use std::io::{BufRead, BufReader};
    use std::time::Duration;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let (tx, rx) = std::sync::mpsc::channel();
    let server = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.write_all(b"INFO {}\r\n").unwrap();
        let mut reader = BufReader::new(socket.try_clone().unwrap());
        for _ in 0..2 {
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
        }
        // The MSG line arrives and the rest of the message never does, as on a
        // connection that dies mid-message.
        socket
            .write_all(b"MSG md.kuru.monusdc.default 1 4\r\n{\"")
            .unwrap();
        rx.recv().unwrap();
    });
    let mut client = NatsClient::connect(&address, "test", &[]).unwrap();
    client.set_payload_read_timeout(Duration::from_millis(100));
    let error = loop {
        match client.next_message_timeout(Duration::from_millis(10)) {
            Ok(Some(_)) => panic!("a payload that never lands must not parse"),
            Ok(None) => {}
            Err(error) => break format!("{error:#}"),
        }
    };
    assert!(error.contains("failed to read NATS payload"), "{error}");
    tx.send(()).unwrap();
    server.join().unwrap();
}
