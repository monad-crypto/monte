use crate::apply::apply_envelope;
use crate::config::ViewerConfig;
use crate::control::apply_control_response_status;
use crate::http::{cors_headers, handle_http_client, query_param};
use crate::state::{LOG_EVENT_BACKLOG, SharedState, ViewerStrategy};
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

#[test]
fn parses_book_snapshot_envelope() {
    let payload = json!({
        "schema_version": 1,
        "feed_id": "KURU.MONUSDC.default",
        "exchange": "KURU",
        "instrument": "MONUSDC",
        "channel": "default",
        "publisher_sequence": 7,
        "publisher_session_id": "session-1",
        "packet_type": "Data",
        "event_ts_ns": 1780000000000000000_u64,
        "received_ts_ns": 1780000000000000100_u64,
        "updates": [{
            "type": "BookSnapshot",
            "bids": [{"price": 1.01, "quantity": 10.0}],
            "asks": [{"price": 1.02, "quantity": 11.0}]
        }]
    });

    let parsed = parse_market_data_envelope(payload.to_string().as_bytes())
        .unwrap()
        .unwrap();
    assert_eq!(parsed.meta.instrument.as_str(), "KURU.MONUSDC");
    assert_eq!(parsed.meta.publisher_sequence, Some(7));
    let packet = parsed.packet.unwrap();
    assert_eq!(packet.len(), 1);
    assert_eq!(packet.instrument().as_str(), "KURU.MONUSDC");
    let snapshot = packet.updates()[0].as_book_snapshot().unwrap();
    assert_eq!(snapshot.bids[0].price, 1.01);
    assert_eq!(snapshot.asks[0].quantity(), 11.0);
}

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
            "instrument": "KURU.MONUSDC",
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
