//! End-to-end tests for Kraken Spot order entry against a fake HTTP + WS v2
//! Kraken server.

use super::live::{KrakenLiveConfig, RecoveryLimits, spawn_live_venue_with};
use super::signing::KrakenCredentials;
use algo_mm_core::{
    ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce, VenueOrderId,
};
use algo_mm_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    SubmitOrderRequest, TimedOrderEvent,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const TEST_API_KEY: &str = "test-kraken-api-key";
const TEST_API_SECRET: &str = "kQH5HW/8p1uGOVjbgWA7FunAmGO8lsSUXNsu3eow76sz84Q18fWxnyRzBHCd3pd5nE9qa99HAZtuZuj6F1huXg==";

#[derive(Default)]
struct FakeState {
    pair_status: String,
    open_orders: BTreeMap<String, Value>,
    queried_orders: BTreeMap<String, Value>,
    trades: BTreeMap<String, Value>,
    base_balance: String,
    quote_balance: String,
    cancelled_txids: Vec<String>,
    ws_tokens_issued: usize,
    ws_received: Vec<Value>,
    /// Scripted WS actions triggered when a message arrives or proactively.
    ws_outbound: VecDeque<WsDirective>,
    /// Verified API-Sign headers on every private REST request.
    verified_rest_signatures: usize,
    /// Recorded request bodies for `/0/private/TradesHistory`.
    trades_history_bodies: Vec<Value>,
    /// When true, `/0/private/TradesHistory` always returns a non-empty `cursor.next`.
    trades_history_always_more: bool,
}

enum WsDirective {
    Send(Value),
    Close,
}

struct FakeKraken {
    rest_url: String,
    ws_url: String,
    state: Arc<Mutex<FakeState>>,
    ws_push: mpsc::UnboundedSender<WsDirective>,
}

impl FakeKraken {
    fn start() -> Self {
        let state = Arc::new(Mutex::new(FakeState {
            pair_status: "online".to_owned(),
            base_balance: "1.0".to_owned(),
            quote_balance: "100000.0".to_owned(),
            ..FakeState::default()
        }));
        let (ws_push, ws_push_rx) = mpsc::unbounded_channel();
        let ws_push_rx = Arc::new(tokio::sync::Mutex::new(ws_push_rx));
        let (addr_tx, addr_rx) = std::sync::mpsc::sync_channel(1);

        let bg_state = Arc::clone(&state);
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async move {
                let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let http_addr = http_listener.local_addr().unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                let _ = addr_tx.send((format!("http://{http_addr}"), format!("ws://{ws_addr}")));

                let http_state = Arc::clone(&bg_state);
                let http_task = tokio::spawn(async move {
                    loop {
                        let Ok((mut stream, _)) = http_listener.accept().await else {
                            break;
                        };
                        let state = Arc::clone(&http_state);
                        tokio::spawn(async move {
                            let mut buf = vec![0u8; 65536];
                            let Ok(n) = stream.read(&mut buf).await else {
                                return;
                            };
                            if n == 0 {
                                return;
                            }
                            let req = String::from_utf8_lossy(&buf[..n]);
                            let (status, body) = handle_http(&req, &state);
                            let resp = format!(
                                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                body.len(),
                                body
                            );
                            let _ = stream.write_all(resp.as_bytes()).await;
                        });
                    }
                });

                let ws_state = Arc::clone(&bg_state);
                let ws_rx = Arc::clone(&ws_push_rx);
                let ws_task = tokio::spawn(async move {
                    loop {
                        let Ok((stream, _)) = ws_listener.accept().await else {
                            break;
                        };
                        let state = Arc::clone(&ws_state);
                        let rx = Arc::clone(&ws_rx);
                        tokio::spawn(async move {
                            let Ok(mut ws) = accept_async(stream).await else {
                                return;
                            };
                            loop {
                                let mut rx_guard = rx.lock().await;
                                tokio::select! {
                                    directive = rx_guard.recv() => {
                                        drop(rx_guard);
                                        match directive {
                                            Some(WsDirective::Send(val)) => {
                                                if ws.send(Message::Text(val.to_string().into())).await.is_err() {
                                                    break;
                                                }
                                            }
                                            Some(WsDirective::Close) | None => {
                                                let _ = ws.close(None).await;
                                                break;
                                            }
                                        }
                                    }
                                    msg = ws.next() => {
                                        drop(rx_guard);
                                        let Some(Ok(Message::Text(text))) = msg else {
                                            break;
                                        };
                                        let val: Value = serde_json::from_str(&text).unwrap();
                                        let reply = handle_ws_inbound(&val, &state);
                                        for d in reply {
                                            match d {
                                                WsDirective::Send(v) => {
                                                    if ws.send(Message::Text(v.to_string().into())).await.is_err() {
                                                        return;
                                                    }
                                                }
                                                WsDirective::Close => {
                                                    let _ = ws.close(None).await;
                                                    return;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        });
                    }
                });

                let _ = tokio::join!(http_task, ws_task);
            });
        });

        let (rest_url, ws_url) = addr_rx.recv().unwrap();
        Self {
            rest_url,
            ws_url,
            state,
            ws_push,
        }
    }

    fn config(&self) -> KrakenLiveConfig {
        KrakenLiveConfig {
            instrument: InstrumentId::from("KRAKEN.BTCUSD"),
            pair: "BTC/USD".to_owned(),
            tick_size: 0.1,
            rest_url: self.rest_url.clone(),
            websocket_url: self.ws_url.clone(),
            api_key: TEST_API_KEY.to_owned(),
            api_secret_b64: TEST_API_SECRET.to_owned(),
        }
    }

    fn connect(&self) -> Result<crate::WorkerVenue, algo_mm_execution::ExecutionError> {
        let creds = KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap();
        let limits = RecoveryLimits {
            reconnect: Duration::from_secs(5),
            settle: Duration::from_secs(2),
            poll: Duration::from_millis(50),
        };
        spawn_live_venue_with(self.config(), creds, limits).map(|(v, _)| v)
    }

    fn push_ws(&self, val: Value) {
        let _ = self.ws_push.send(WsDirective::Send(val));
    }

    fn close_ws(&self) {
        let _ = self.ws_push.send(WsDirective::Close);
    }
}

fn handle_http(req: &str, state: &Arc<Mutex<FakeState>>) -> (&'static str, String) {
    let first_line = req.lines().next().unwrap_or("");
    let path_and_query = first_line.split_whitespace().nth(1).unwrap_or("/");
    let path = path_and_query.split('?').next().unwrap_or("/");
    let body = req.split("\r\n\r\n").nth(1).unwrap_or("");

    if path.starts_with("/0/private/") {
        let mut api_key = None;
        let mut api_sign = None;
        for line in req.lines().skip(1) {
            if line.is_empty() {
                break;
            }
            if let Some((k, v)) = line.split_once(':') {
                if k.eq_ignore_ascii_case("API-Key") {
                    api_key = Some(v.trim());
                } else if k.eq_ignore_ascii_case("API-Sign") {
                    api_sign = Some(v.trim());
                }
            }
        }
        let parsed: Value = serde_json::from_str(body).unwrap_or_default();
        let nonce = parsed["nonce"].as_u64().unwrap_or(0);
        let creds = KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap();
        let expected_sig = creds.sign(path, nonce, body);
        assert_eq!(api_key, Some(TEST_API_KEY), "wrong API-Key header");
        assert_eq!(api_sign, Some(expected_sig.as_str()), "wrong API-Sign header");
        state.lock().unwrap().verified_rest_signatures += 1;
    }

    let mut st = state.lock().unwrap();
    match path {
        "/0/public/AssetPairs" => (
            "200 OK",
            json!({
                "error": [],
                "result": {
                    "BTC/USD": {
                        "altname": "XBTUSD",
                        "wsname": "XBT/USD",
                        "lot": "unit",
                        "lot_multiplier": 1,
                        "pair_decimals": 1,
                        "lot_decimals": 8,
                        "ordermin": "0.0001",
                        "costmin": "1.0",
                        "tick_size": "0.1",
                        "status": st.pair_status,
                    }
                }
            })
            .to_string(),
        ),
        "/0/private/GetWebSocketsToken" => {
            st.ws_tokens_issued += 1;
            let n = st.ws_tokens_issued;
            (
                "200 OK",
                json!({
                    "error": [],
                    "result": { "token": format!("tok-{n}"), "expires": 900 }
                })
                .to_string(),
            )
        }
        "/0/private/OpenOrders" => (
            "200 OK",
            json!({
                "error": [],
                "result": { "open": st.open_orders }
            })
            .to_string(),
        ),
        "/0/private/CancelOrder" => {
            let parsed: Value = serde_json::from_str(body).unwrap_or_default();
            if let Some(txid) = parsed["txid"].as_str() {
                st.cancelled_txids.push(txid.to_owned());
                st.open_orders.remove(txid);
            } else if let Some(cid) = parsed["cl_ord_id"].as_str() {
                let to_remove: Vec<String> = st
                    .open_orders
                    .iter()
                    .filter(|(_, v)| v["cl_ord_id"].as_str() == Some(cid))
                    .map(|(k, _)| k.clone())
                    .collect();
                for txid in to_remove {
                    st.cancelled_txids.push(txid.clone());
                    st.open_orders.remove(&txid);
                }
            }
            ("200 OK", json!({"error": [], "result": {"count": 1}}).to_string())
        }
        "/0/private/QueryOrders" => {
            let parsed: Value = serde_json::from_str(body).unwrap_or_default();
            let mut result = serde_json::Map::new();
            if let Some(txids) = parsed["txid"].as_str() {
                for txid in txids.split(',') {
                    if let Some(info) = st.queried_orders.get(txid) {
                        result.insert(txid.to_owned(), info.clone());
                    }
                }
            } else if let Some(cid) = parsed["cl_ord_id"].as_str() {
                for (txid, info) in &st.queried_orders {
                    if info["cl_ord_id"].as_str() == Some(cid) {
                        result.insert(txid.clone(), info.clone());
                    }
                }
            }
            ("200 OK", json!({"error": [], "result": result}).to_string())
        }
        "/0/private/TradesHistory" => {
            if let Ok(parsed) = serde_json::from_str::<Value>(body) {
                st.trades_history_bodies.push(parsed);
            }
            let mut result = json!({
                "trades": st.trades,
                "count": st.trades.len(),
            });
            if st.trades_history_always_more {
                result["cursor"] = json!({ "next": "cursor-next-page" });
            }
            (
                "200 OK",
                json!({ "error": [], "result": result }).to_string(),
            )
        }
        "/0/private/Balance" => (
            "200 OK",
            json!({
                "error": [],
                "result": {
                    "BTC": st.base_balance,
                    "USD": st.quote_balance,
                }
            })
            .to_string(),
        ),
        _ => ("404 Not Found", json!({"error": ["Unknown endpoint"]}).to_string()),
    }
}

fn handle_ws_inbound(val: &Value, state: &Arc<Mutex<FakeState>>) -> Vec<WsDirective> {
    let mut st = state.lock().unwrap();
    st.ws_received.push(val.clone());
    match val["method"].as_str() {
        Some("subscribe") => {
            vec![WsDirective::Send(json!({
                "method": "subscribe",
                "result": {
                    "channel": "executions",
                    "snap_orders": false,
                    "snap_trades": false,
                },
                "success": true,
                "req_id": val["req_id"],
                "time_in": "2026-12-06T12:00:00.000000Z",
                "time_out": "2026-12-06T12:00:00.001000Z",
            }))]
        }
        Some("ping") => {
            vec![WsDirective::Send(json!({
                "method": "pong",
                "req_id": val["req_id"],
            }))]
        }
        _ => {
            if let Some(next) = st.ws_outbound.pop_front() {
                vec![next]
            } else {
                Vec::new()
            }
        }
    }
}

fn submit_req(id: &str, side: Side, price: f64, qty: f64, post_only: bool) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("Quoter:test"),
        instrument: InstrumentId::from("KRAKEN.BTCUSD"),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity: qty,
        post_only,
    }
}

fn cancel_req(id: &str, venue_order_id: Option<&str>) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: venue_order_id.map(VenueOrderId::from),
        actor_id: ActorId::from("Quoter:test"),
        instrument: InstrumentId::from("KRAKEN.BTCUSD"),
        side: Side::Buy,
    }
}

fn poll_events_until(venue: &mut crate::WorkerVenue, count: usize) -> Vec<TimedOrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut events = Vec::new();
    while events.len() < count && Instant::now() < deadline {
        events.extend(venue.poll_with_timing());
        if events.len() < count {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    events
}

fn wait_for_ws_method(state: &Arc<Mutex<FakeState>>, method: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Some(found) = state
            .lock()
            .unwrap()
            .ws_received
            .iter()
            .find(|v| v["method"].as_str() == Some(method))
            .cloned()
        {
            return found;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("timed out waiting for WS method {method}");
}

#[test]
fn startup_cancels_resting_orders_and_refuses_other_pairs() {
    let fake = FakeKraken::start();
    fake.state.lock().unwrap().open_orders.insert(
        "O-RESTING-1".to_owned(),
        json!({"descr": {"pair": "XBTUSD"}, "cl_ord_id": "abc"}),
    );
    let venue = fake.connect().unwrap();
    assert_eq!(
        fake.state.lock().unwrap().cancelled_txids,
        vec!["O-RESTING-1"]
    );
    assert!(fake.state.lock().unwrap().verified_rest_signatures >= 4);
    drop(venue);

    // An order resting on another pair stops startup.
    let fake2 = FakeKraken::start();
    fake2.state.lock().unwrap().open_orders.insert(
        "O-OTHER-1".to_owned(),
        json!({"descr": {"pair": "ETHUSD"}}),
    );
    let err = fake2.connect().err().unwrap().to_string();
    assert!(err.contains("another pair"), "{err}");

    // Offline pair stops startup.
    let fake3 = FakeKraken::start();
    fake3.state.lock().unwrap().pair_status = "cancel_only".to_owned();
    let err = fake3.connect().err().unwrap().to_string();
    assert!(err.contains("not online"), "{err}");
}

#[test]
fn submit_fill_with_quote_fee_and_cancel_flow() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("ord-1", Side::Buy, 65_000.5, 0.01, true))
        .unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    assert_eq!(sent["params"]["symbol"], "BTC/USD");
    assert_eq!(sent["params"]["side"], "buy");
    assert_eq!(sent["params"]["post_only"], true);
    assert_eq!(sent["params"]["fee_preference"], "quote");
    let cl_ord_id = sent["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    assert_eq!(cl_ord_id.len(), 32);
    let req_id = sent["req_id"].as_u64().unwrap();

    // Send add_order reply.
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req_id,
        "success": true,
        "result": { "order_id": "O-KRK-1", "cl_ord_id": cl_ord_id },
        "time_in": "2026-12-06T12:00:01.000000Z",
        "time_out": "2026-12-06T12:00:01.001000Z",
    }));
    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Accepted { venue_order_id, .. } if venue_order_id.as_str() == "O-KRK-1"
    ));
    assert!(events[0].timing.venue_ts.is_some());

    // Partial fill on executions channel.
    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "trade",
            "exec_id": "T-EXEC-1",
            "order_id": "O-KRK-1",
            "cl_ord_id": cl_ord_id,
            "symbol": "BTC/USD",
            "side": "buy",
            "last_qty": 0.004,
            "last_price": 65_000.5,
            "liquidity_ind": "m",
            "fees": [{"asset": "USD", "qty": 0.26}],
            "timestamp": "2026-12-06T12:00:02.000000Z",
        }]
    }));
    let events = poll_events_until(&mut venue, 1);
    match &events[0].event {
        OrderEvent::Filled {
            price,
            quantity,
            fee_quote,
            liquidity,
            ..
        } => {
            assert_eq!(*price, 65_000.5);
            assert!((quantity - 0.004).abs() < 1e-12);
            assert!((fee_quote - 0.26).abs() < 1e-12);
            assert_eq!(*liquidity, FillLiquidity::Passive);
        }
        other => panic!("expected Filled, got {other:?}"),
    }

    // Cancel remaining.
    venue.cancel(cancel_req("ord-1", Some("O-KRK-1"))).unwrap();
    let cancel_msg = wait_for_ws_method(&fake.state, "cancel_order");
    assert_eq!(cancel_msg["params"]["cl_ord_id"], json!([cl_ord_id]));
    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "canceled",
            "order_id": "O-KRK-1",
            "cl_ord_id": cl_ord_id,
            "cum_qty": 0.004,
            "reason": "User requested",
            "timestamp": "2026-12-06T12:00:03.000000Z",
        }]
    }));
    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::CancelAccepted { .. }
    ));
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    // 1. Locally rejected (off-tick price).
    venue
        .submit(submit_req("bad-tick", Side::Buy, 65_000.05, 0.01, false))
        .unwrap();
    // 2. Locally rejected (below ordermin).
    venue
        .submit(submit_req("too-small", Side::Buy, 65_000.0, 0.00001, false))
        .unwrap();
    // 3. Cancel of unknown order (refused locally).
    venue.cancel(cancel_req("missing", None)).unwrap();
    // 4. Valid order sent over WS.
    venue
        .submit(submit_req("good-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();

    let events = poll_events_until(&mut venue, 3);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidPrice(_),
            ..
        }
    ));
    assert!(matches!(
        &events[1].event,
        OrderEvent::Rejected {
            reason: RejectReason::InvalidSize(_),
            ..
        }
    ));
    assert!(matches!(
        &events[2].event,
        OrderEvent::CancelRejected {
            reason: RejectReason::OrderNotLive(_),
            ..
        }
    ));

    let _ = wait_for_ws_method(&fake.state, "add_order");
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut timed = Vec::new();
    while timed.len() < 4 && Instant::now() < deadline {
        timed.extend(venue.poll_action_lifecycle_timestamps());
        if timed.len() < 4 {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    assert_eq!(timed.len(), 4, "every request must be timed: {timed:?}");
    let good = timed
        .iter()
        .find(|t| t.internal_order_id.as_str() == "good-1")
        .unwrap();
    assert!(good.timing.send_start_ts.is_some());
    assert!(good.timing.send_done_ts.is_some());
}

#[test]
fn reconnect_recovery_settles_missed_fill_and_confirms_balance() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("rec-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    let cl_ord_id = sent["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let req_id = sent["req_id"].as_u64().unwrap();

    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req_id,
        "success": true,
        "result": { "order_id": "O-REC-1", "cl_ord_id": cl_ord_id },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    // Prepare REST state for recovery: order filled 0.01 BTC while disconnected,
    // and base balance moved from 1.0 to 1.01.
    {
        let mut st = fake.state.lock().unwrap();
        st.queried_orders.insert(
            "O-REC-1".to_owned(),
            json!({
                "status": "closed",
                "vol_exec": "0.01000000",
                "cl_ord_id": cl_ord_id,
            }),
        );
        st.trades.insert(
            "T-REC-1".to_owned(),
            json!({
                "ordertxid": "O-REC-1",
                "type": "buy",
                "price": "65000.0",
                "vol": "0.01000000",
                "fee": "0.65",
                "maker": true,
                "time": 1765022405.0,
            }),
        );
        st.base_balance = "1.01".to_owned();
    }

    // Drop the websocket to trigger recovery.
    fake.close_ws();

    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Filled { quantity, fee_quote, .. }
            if (*quantity - 0.01).abs() < 1e-12 && (*fee_quote - 0.65).abs() < 1e-12
    ));
    // Reconnect fetched a second WS token and venue stayed healthy.
    assert!(fake.state.lock().unwrap().ws_tokens_issued >= 2);
    assert!(venue.check_health().is_ok());
}

#[test]
fn unexplained_fill_is_fatal_and_sweeps_open_orders() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    fake.state.lock().unwrap().open_orders.insert(
        "O-SWEEP-1".to_owned(),
        json!({"descr": {"pair": "XBTUSD"}}),
    );
    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "trade",
            "exec_id": "T-ROGUE-1",
            "order_id": "O-ROGUE-999",
            "symbol": "BTC/USD",
            "side": "sell",
            "last_qty": 0.5,
            "last_price": 65_000.0,
            "timestamp": "2026-12-06T12:00:05.000000Z",
        }]
    }));

    let deadline = Instant::now() + Duration::from_secs(3);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        let _ = venue.poll_with_timing();
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(venue.check_health().is_err());

    let deadline = Instant::now() + Duration::from_secs(2);
    while !fake
        .state
        .lock()
        .unwrap()
        .cancelled_txids
        .contains(&"O-SWEEP-1".to_owned())
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        fake.state
            .lock()
            .unwrap()
            .cancelled_txids
            .contains(&"O-SWEEP-1".to_owned())
    );
}

#[test]
fn full_fill_removes_order_and_shutdown_cancels_remaining_open_orders() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    // Order 1: fills completely on a single `trade` event with `order_status: "filled"`.
    venue
        .submit(submit_req("fill-done", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let sent1 = wait_for_ws_method(&fake.state, "add_order");
    let cloid1 = sent1["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let req1 = sent1["req_id"].as_u64().unwrap();
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req1,
        "success": true,
        "result": { "order_id": "O-FILL-1", "cl_ord_id": cloid1 },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "trade",
            "exec_id": "T-FULL-1",
            "order_id": "O-FILL-1",
            "cl_ord_id": cloid1,
            "symbol": "BTC/USD",
            "side": "buy",
            "last_qty": 0.01,
            "last_price": 65_000.0,
            "order_status": "filled",
            "liquidity_ind": "m",
            "fees": [{"asset": "USD", "qty": 0.65}],
            "timestamp": "2026-12-06T12:00:02.000000Z",
        }]
    }));
    let events = poll_events_until(&mut venue, 1);
    assert!(matches!(
        &events[0].event,
        OrderEvent::Filled {
            left_book: true,
            ..
        }
    ));

    // Order 2 stays resting when the venue is dropped; another pair's order is
    // also in REST OpenOrders and must not block sweeping our pair's order.
    venue
        .submit(submit_req("open-at-drop", Side::Buy, 64_000.0, 0.01, false))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let sent2 = loop {
        let found = fake
            .state
            .lock()
            .unwrap()
            .ws_received
            .iter()
            .filter(|v| v["method"].as_str() == Some("add_order"))
            .nth(1)
            .cloned();
        if let Some(v) = found {
            break v;
        }
        assert!(Instant::now() < deadline, "timed out waiting for 2nd add_order");
        std::thread::sleep(Duration::from_millis(10));
    };
    let cloid2 = sent2["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let req2 = sent2["req_id"].as_u64().unwrap();
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req2,
        "success": true,
        "result": { "order_id": "O-OPEN-2", "cl_ord_id": cloid2 },
        "time_in": "2026-12-06T12:00:03.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    {
        let mut st = fake.state.lock().unwrap();
        st.open_orders.insert(
            "O-OPEN-2".to_owned(),
            json!({"descr": {"pair": "XBTUSD"}, "cl_ord_id": cloid2}),
        );
        st.open_orders.insert(
            "O-OTHER-PAIR".to_owned(),
            json!({"descr": {"pair": "ETHUSD"}}),
        );
    }

    drop(venue);

    // Shutdown sent WS cancel only for cloid2 (not the already-filled cloid1),
    // and REST sweep cancelled O-OPEN-2 without aborting on O-OTHER-PAIR.
    let st = fake.state.lock().unwrap();
    let cancel_msg = st
        .ws_received
        .iter()
        .find(|v| v["method"].as_str() == Some("cancel_order"))
        .expect("shutdown should send WS cancel_order");
    assert_eq!(cancel_msg["params"]["cl_ord_id"], json!([cloid2]));
    assert!(st.cancelled_txids.contains(&"O-OPEN-2".to_owned()));
    assert!(!st.cancelled_txids.contains(&"O-OTHER-PAIR".to_owned()));
}

#[test]
fn early_cancel_retries_when_ack_arrives_before_unknown_order_reply() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("race-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let add_msg = wait_for_ws_method(&fake.state, "add_order");
    let cloid = add_msg["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let add_req = add_msg["req_id"].as_u64().unwrap();

    // Send cancel before add_order ack arrives.
    venue.cancel(cancel_req("race-1", None)).unwrap();
    let cancel_msg = wait_for_ws_method(&fake.state, "cancel_order");
    let cancel_req_id = cancel_msg["req_id"].as_u64().unwrap();

    // add_order ack arrives FIRST, then the early cancel's Unknown order reply.
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": add_req,
        "success": true,
        "result": { "order_id": "O-RACE-1", "cl_ord_id": cloid },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    fake.push_ws(json!({
        "method": "cancel_order",
        "req_id": cancel_req_id,
        "success": false,
        "error": "EOrder:Unknown order",
        "time_in": "2026-12-06T12:00:01.100000Z",
    }));

    // Adapter should automatically send a second cancel_order without emitting CancelRejected.
    let deadline = Instant::now() + Duration::from_secs(3);
    while fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("cancel_order"))
        .count()
        < 2
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(
        fake.state
            .lock()
            .unwrap()
            .ws_received
            .iter()
            .filter(|v| v["method"].as_str() == Some("cancel_order"))
            .count(),
        2
    );
    assert!(venue.poll_with_timing().is_empty());
}

#[test]
fn recovery_unrequested_cancel_emits_expired_and_balance_mismatch_is_fatal() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("unreq-1", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    let sent = wait_for_ws_method(&fake.state, "add_order");
    let cloid = sent["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let req_id = sent["req_id"].as_u64().unwrap();
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": req_id,
        "success": true,
        "result": { "order_id": "O-UNREQ-1", "cl_ord_id": cloid },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    let _ = poll_events_until(&mut venue, 1);

    // Strategy never cancelled `unreq-1`; recovery cancels it on Kraken (status: canceled)
    // and we simulate an unexplained balance drift (1.0 -> 2.0) to verify fatal detection.
    {
        let mut st = fake.state.lock().unwrap();
        st.queried_orders.insert(
            "O-UNREQ-1".to_owned(),
            json!({
                "status": "canceled",
                "vol_exec": "0.0",
                "cl_ord_id": cloid,
                "closetm": 1733486405.5,
            }),
        );
        st.base_balance = "2.0".to_owned();
    }

    fake.close_ws();

    // Unrequested cancel must emit Expired (never CancelAccepted on a Resting order)
    // and preserve Kraken's REST `closetm` in `venue_ts`.
    let events = poll_events_until(&mut venue, 1);
    assert!(
        matches!(&events[0].event, OrderEvent::Expired { .. }),
        "expected Expired, got {:?}",
        events[0].event
    );
    assert_eq!(events[0].timing.venue_ts, Some(1_733_486_405_500_000_000));

    // Balance mismatch past settle deadline must latch fatal.
    let deadline = Instant::now() + Duration::from_secs(5);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        let _ = venue.poll_with_timing();
        std::thread::sleep(Duration::from_millis(20));
    }
    let err = venue.check_health().unwrap_err().to_string();
    assert!(err.contains("position"), "{err}");
}

#[test]
fn simultaneous_cancels_do_not_cross_contaminate_on_unknown_order() {
    let fake = FakeKraken::start();
    let mut venue = fake.connect().unwrap();

    venue
        .submit(submit_req("sim-a", Side::Buy, 65_000.0, 0.01, false))
        .unwrap();
    venue
        .submit(submit_req("sim-b", Side::Sell, 66_000.0, 0.01, false))
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    while fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("add_order"))
        .count()
        < 2
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let adds: Vec<Value> = fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("add_order"))
        .cloned()
        .collect();
    assert_eq!(adds.len(), 2);
    let cloid_a = adds[0]["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let cloid_b = adds[1]["params"]["cl_ord_id"].as_str().unwrap().to_owned();
    let add_req_a = adds[0]["req_id"].as_u64().unwrap();
    let add_req_b = adds[1]["req_id"].as_u64().unwrap();

    fake.push_ws(json!({
        "method": "add_order",
        "req_id": add_req_a,
        "success": true,
        "result": { "order_id": "O-SIM-A", "cl_ord_id": cloid_a },
        "time_in": "2026-12-06T12:00:01.000000Z",
    }));
    fake.push_ws(json!({
        "method": "add_order",
        "req_id": add_req_b,
        "success": true,
        "result": { "order_id": "O-SIM-B", "cl_ord_id": cloid_b },
        "time_in": "2026-12-06T12:00:01.001000Z",
    }));
    let _ = poll_events_until(&mut venue, 2);

    // Queue cancels for both orders in the same cycle.
    venue.cancel(cancel_req("sim-a", None)).unwrap();
    venue.cancel(cancel_req("sim-b", None)).unwrap();

    let deadline = Instant::now() + Duration::from_secs(3);
    while fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("cancel_order"))
        .count()
        < 2
        && Instant::now() < deadline
    {
        std::thread::sleep(Duration::from_millis(10));
    }
    let cancels: Vec<Value> = fake
        .state
        .lock()
        .unwrap()
        .ws_received
        .iter()
        .filter(|v| v["method"].as_str() == Some("cancel_order"))
        .cloned()
        .collect();
    assert_eq!(cancels.len(), 2);
    assert_eq!(cancels[0]["params"]["cl_ord_id"], json!([cloid_a]));
    assert_eq!(cancels[1]["params"]["cl_ord_id"], json!([cloid_b]));
    let cancel_req_a = cancels[0]["req_id"].as_u64().unwrap();
    let cancel_req_b = cancels[1]["req_id"].as_u64().unwrap();
    assert_ne!(cancel_req_a, cancel_req_b);

    // Order A fails with an ID-less Unknown order reply; order B succeeds and cancels.
    fake.push_ws(json!({
        "method": "cancel_order",
        "req_id": cancel_req_a,
        "success": false,
        "error": "EOrder:Unknown order",
        "time_in": "2026-12-06T12:00:02.000000Z",
    }));
    fake.push_ws(json!({
        "method": "cancel_order",
        "req_id": cancel_req_b,
        "success": true,
        "result": { "order_id": "O-SIM-B" },
        "time_in": "2026-12-06T12:00:02.001000Z",
    }));
    fake.push_ws(json!({
        "channel": "executions",
        "type": "update",
        "data": [{
            "exec_type": "canceled",
            "order_id": "O-SIM-B",
            "cl_ord_id": cloid_b,
            "symbol": "BTC/USD",
            "cum_qty": 0.0,
            "timestamp": "2026-12-06T12:00:02.002000Z",
        }]
    }));

    let events = poll_events_until(&mut venue, 2);
    assert!(matches!(
        &events[0].event,
        OrderEvent::CancelRejected {
            internal_order_id,
            reason: RejectReason::OrderNotLive(_),
            ..
        } if internal_order_id.as_str() == "sim-a"
    ));
    assert!(matches!(
        &events[1].event,
        OrderEvent::CancelAccepted {
            internal_order_id,
            ..
        } if internal_order_id.as_str() == "sim-b"
    ));
}

#[test]
fn trades_history_sends_consolidate_taker_false_and_errors_on_page_cap() {
    let fake = FakeKraken::start();
    let creds = KrakenCredentials::new(TEST_API_KEY, TEST_API_SECRET).unwrap();
    let rest = crate::kraken::rest::Rest::new(&fake.rest_url, creds).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    // Normal call sends consolidate_taker: false and succeeds.
    let trades = runtime
        .block_on(rest.trades_history("BTC/USD", 1_700_000_000))
        .unwrap();
    assert!(trades.is_empty());
    {
        let st = fake.state.lock().unwrap();
        assert_eq!(st.trades_history_bodies.len(), 1);
        assert_eq!(st.trades_history_bodies[0]["consolidate_taker"], json!(false));
    }

    // Hitting the pagination cap with cursor.next still set returns an error.
    fake.state.lock().unwrap().trades_history_always_more = true;
    let err = runtime
        .block_on(rest.trades_history("BTC/USD", 1_700_000_000))
        .unwrap_err();
    assert!(err.contains("exceeded") && err.contains("pages"), "{err}");
}


