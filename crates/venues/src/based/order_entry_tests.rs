//! End-to-end tests of Based (Atlas) perpetual order entry against a local fake
//! Based API server (HTTP REST + listenKey User Data Stream WebSocket).

use super::Category;
use super::live::{
    BasedLiveConfig, RecoveryLimits, spawn_live_venue_configured, spawn_live_venue_with,
};
use crate::worker::{WorkerVenue, wait_for_timings};
use futures_util::{SinkExt, StreamExt};
use monte_core::{ActorId, InstrumentId, InternalOrderId, OrderType, Side, TimeInForce};
use monte_execution::{
    CancelOrderRequest, ExecutionVenue, FillLiquidity, OrderEvent, RejectReason,
    ReplaceOrderRequest, SubmitOrderRequest,
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, Debug)]
struct FakeOrder {
    order_id: u64,
    client_order_id: String,
    symbol: String,
    side: String,
    price: String,
    qty: String,
    executed_qty: String,
    status: String,
}

#[derive(Default)]
struct FakeState {
    dual_side_position: bool,
    leverage_set: Option<(String, u32)>,
    countdown_calls: Vec<(String, u64)>,
    fail_next_countdown: bool,
    open_orders: Vec<FakeOrder>,
    all_orders: HashMap<String, FakeOrder>,
    trades: Vec<Value>,
    perp_position: String,
    next_oid: u64,
    next_place_error: Option<(u16, i64, String)>,
    next_cancel_error: Option<(u16, i64, String)>,
    next_modify_error: Option<(u16, i64, String)>,
    cancel_all_calls: usize,
    listen_key_deletes: usize,
    user_stream_tx: Option<mpsc::UnboundedSender<String>>,
    drop_user_stream_tx: Option<mpsc::UnboundedSender<()>>,
}

struct FakeBased {
    state: Arc<Mutex<FakeState>>,
    rest_url: String,
    user_stream_url: String,
    _thread: std::thread::JoinHandle<()>,
}

impl FakeBased {
    fn start() -> Self {
        let state = Arc::new(Mutex::new(FakeState {
            perp_position: "0".into(),
            next_oid: 1000,
            ..FakeState::default()
        }));
        let (addr_tx, addr_rx) = std::sync::mpsc::channel();
        let state_bg = Arc::clone(&state);
        let thread = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let ws_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let rest_addr = rest_listener.local_addr().unwrap();
                let ws_addr = ws_listener.local_addr().unwrap();
                let _ = addr_tx.send((rest_addr, ws_addr));

                let s1 = Arc::clone(&state_bg);
                tokio::spawn(async move {
                    while let Ok((stream, _)) = rest_listener.accept().await {
                        let s = Arc::clone(&s1);
                        tokio::spawn(handle_rest(stream, s));
                    }
                });
                let s2 = Arc::clone(&state_bg);
                while let Ok((stream, _)) = ws_listener.accept().await {
                    let s = Arc::clone(&s2);
                    tokio::spawn(handle_user_ws(stream, s));
                }
            });
        });
        let (rest_addr, ws_addr) = addr_rx.recv().unwrap();
        Self {
            state,
            rest_url: format!("http://{rest_addr}"),
            user_stream_url: format!("ws://{ws_addr}/ws"),
            _thread: thread,
        }
    }

    fn config(&self) -> BasedLiveConfig {
        BasedLiveConfig {
            instrument: InstrumentId::from("BASED.BTCUSDTP"),
            category: Category::Perp,
            symbol: "BTCUSDT".into(),
            tick_size: 1.0,
            leverage: Some(10),
            rest_url: self.rest_url.clone(),
            user_stream_url: self.user_stream_url.clone(),
            api_key: "wLf0dv3OFCLLFyWuc4bTYNChHZfrN991ctHODYLt9G4vRW7aAP1u3CvmlPAgyEpj".into(),
            api_secret: "7znXSMC5I1S6JEpy0DNkrfWp5iBCUeJCs5OOAuttBKnVAja0IIoJBDqIjVfHHwzb".into(),
        }
    }

    fn push_ws(&self, payload: Value) {
        let tx = self.state.lock().unwrap().user_stream_tx.clone().unwrap();
        tx.send(payload.to_string()).unwrap();
    }

    fn drop_ws(&self) {
        if let Some(tx) = self.state.lock().unwrap().drop_user_stream_tx.clone() {
            let _ = tx.send(());
        }
    }
}

fn fast_limits() -> RecoveryLimits {
    RecoveryLimits {
        reconnect: Duration::from_secs(5),
        settle: Duration::from_secs(5),
        poll: Duration::from_millis(20),
    }
}

async fn handle_user_ws(stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let Ok(mut ws) = tokio_tungstenite::accept_async(stream).await else {
        return;
    };
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let (drop_tx, mut drop_rx) = mpsc::unbounded_channel::<()>();
    {
        let mut st = state.lock().unwrap();
        st.user_stream_tx = Some(tx);
        st.drop_user_stream_tx = Some(drop_tx);
    }
    loop {
        tokio::select! {
            Some(text) = rx.recv() => {
                if ws.send(Message::Text(text.into())).await.is_err() {
                    break;
                }
            }
            Some(()) = drop_rx.recv() => {
                let _ = ws.close(None).await;
                break;
            }
            frame = ws.next() => {
                match frame {
                    Some(Ok(Message::Ping(p))) => {
                        let _ = ws.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
        }
    }
}

fn parse_query(target: &str) -> (&str, HashMap<String, String>) {
    let (path, qs) = target.split_once('?').unwrap_or((target, ""));
    let mut map = HashMap::new();
    for pair in qs.split('&').filter(|s| !s.is_empty()) {
        if let Some((k, v)) = pair.split_once('=') {
            map.insert(k.to_owned(), v.to_owned());
        }
    }
    (path, map)
}

async fn handle_rest(mut stream: TcpStream, state: Arc<Mutex<FakeState>>) {
    let mut buf = vec![0u8; 8192];
    let Ok(n) = stream.read(&mut buf).await else {
        return;
    };
    if n == 0 {
        return;
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let first_line = req.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let (path, params) = parse_query(target);

    let (status, body) = dispatch_rest(method, path, &params, &state);
    let body_str = body.to_string();
    let resp = format!(
        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
        body_str.len()
    );
    let _ = stream.write_all(resp.as_bytes()).await;
}

fn dispatch_rest(
    method: &str,
    path: &str,
    params: &HashMap<String, String>,
    state: &Arc<Mutex<FakeState>>,
) -> (u16, Value) {
    let mut st = state.lock().unwrap();
    match (method, path) {
        ("GET", "/fapi/v1/time") => (200, json!({"serverTime": 1_793_585_071_728u64})),
        ("GET", "/fapi/v1/exchangeInfo") => (
            200,
            json!({
                "symbols": [{
                    "symbol": "BTCUSDT",
                    "contractType": "PERPETUAL",
                    "status": "TRADING",
                    "baseAsset": "BTC",
                    "quoteAsset": "USDT",
                    "marginAsset": "USDT",
                    "atlasSymbol": "BTCUSDT-PERP",
                    "atlasMarketId": 1,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "1"},
                        {"filterType": "LOT_SIZE", "minQty": "0.00001", "stepSize": "0.00001"},
                        {"filterType": "MIN_NOTIONAL", "notional": "10"}
                    ]
                }]
            }),
        ),
        ("GET", "/fapi/v1/positionSide/dual") => {
            (200, json!({"dualSidePosition": st.dual_side_position}))
        }
        ("POST", "/fapi/v1/leverage") => {
            let sym = params.get("symbol").cloned().unwrap_or_default();
            let lev: u32 = params
                .get("leverage")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1);
            st.leverage_set = Some((sym.clone(), lev));
            (200, json!({"symbol": sym, "leverage": lev}))
        }
        ("POST", "/fapi/v1/countdownCancelAll") => {
            let sym = params.get("symbol").cloned().unwrap_or_default();
            let ms: u64 = params
                .get("countdownTime")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            if st.fail_next_countdown {
                st.fail_next_countdown = false;
                return (503, json!({"code": -1008, "msg": "Server busy"}));
            }
            st.countdown_calls.push((sym.clone(), ms));
            (
                200,
                json!({"symbol": sym, "countdownTime": ms.to_string()}),
            )
        }
        ("POST", "/fapi/v1/listenKey") => (200, json!({"listenKey": "fake_based_listen_key_64chars"})),
        ("PUT", "/fapi/v1/listenKey") => (200, json!({})),
        ("DELETE", "/fapi/v1/listenKey") => {
            st.listen_key_deletes += 1;
            (200, json!({}))
        }
        ("GET", "/fapi/v2/account") => (
            200,
            json!({
                "assets": [{"asset": "USDT", "walletBalance": "10000.0"}],
                "positions": [{
                    "symbol": "BTCUSDT",
                    "positionSide": "BOTH",
                    "positionAmt": st.perp_position
                }]
            }),
        ),
        ("GET", "/fapi/v1/openOrders") => {
            let arr: Vec<Value> = st
                .open_orders
                .iter()
                .map(|o| {
                    json!({
                        "symbol": o.symbol,
                        "orderId": o.order_id,
                        "clientOrderId": o.client_order_id,
                        "status": o.status,
                    })
                })
                .collect();
            (200, Value::Array(arr))
        }
        ("POST", "/fapi/v1/order") => {
            if let Some((status, code, msg)) = st.next_place_error.take() {
                return (status, json!({"code": code, "msg": msg}));
            }
            st.next_oid += 1;
            let oid = st.next_oid;
            let cloid = params.get("newClientOrderId").cloned().unwrap_or_default();
            let order = FakeOrder {
                order_id: oid,
                client_order_id: cloid.clone(),
                symbol: params.get("symbol").cloned().unwrap_or_default(),
                side: params.get("side").cloned().unwrap_or_default(),
                price: params.get("price").cloned().unwrap_or_default(),
                qty: params.get("quantity").cloned().unwrap_or_default(),
                executed_qty: "0".into(),
                status: "NEW".into(),
            };
            st.open_orders.push(order.clone());
            st.all_orders.insert(cloid.clone(), order.clone());
            (
                200,
                json!({
                    "orderId": oid,
                    "symbol": order.symbol,
                    "clientOrderId": cloid,
                    "status": "NEW",
                    "origQty": order.qty,
                    "executedQty": "0",
                    "price": order.price,
                    "updateTime": 1_793_585_072_000u64,
                }),
            )
        }
        ("PUT", "/fapi/v1/order") => {
            if let Some((status, code, msg)) = st.next_modify_error.take() {
                return (status, json!({"code": code, "msg": msg}));
            }
            let cloid = params.get("origClientOrderId").cloned().unwrap_or_default();
            let new_price = params.get("price").cloned().unwrap_or_default();
            let new_qty = params.get("quantity").cloned().unwrap_or_default();
            if let Some(o) = st.open_orders.iter_mut().find(|o| o.client_order_id == cloid) {
                o.price = new_price.clone();
                o.qty = new_qty.clone();
                let updated = o.clone();
                st.all_orders.insert(cloid.clone(), updated.clone());
                if let Some(tx) = &st.user_stream_tx {
                    let _ = tx.send(
                        json!({
                            "e": "ORDER_TRADE_UPDATE",
                            "E": 1_793_585_072_500u64,
                            "T": 1_793_585_072_495u64,
                            "o": {
                                "s": updated.symbol,
                                "c": updated.client_order_id,
                                "S": updated.side,
                                "o": "LIMIT",
                                "f": "GTX",
                                "q": updated.qty,
                                "p": updated.price,
                                "x": "AMENDMENT",
                                "X": "NEW",
                                "i": updated.order_id,
                                "l": "0",
                                "z": updated.executed_qty,
                                "L": "0",
                                "N": "USDT",
                                "n": "0",
                                "T": 1_793_585_072_495u64,
                                "t": 0,
                                "m": false
                            }
                        })
                        .to_string(),
                    );
                }
                return (
                    200,
                    json!({
                        "orderId": updated.order_id,
                        "symbol": updated.symbol,
                        "clientOrderId": updated.client_order_id,
                        "status": "NEW",
                        "origQty": updated.qty,
                        "executedQty": updated.executed_qty,
                        "price": updated.price,
                        "updateTime": 1_793_585_072_500u64,
                    }),
                );
            }
            (400, json!({"code": -2013, "msg": "Order does not exist."}))
        }
        ("DELETE", "/fapi/v1/order") => {
            if let Some((status, code, msg)) = st.next_cancel_error.take() {
                return (status, json!({"code": code, "msg": msg}));
            }
            let cloid = params.get("origClientOrderId").cloned().unwrap_or_default();
            if let Some(pos) = st
                .open_orders
                .iter()
                .position(|o| o.client_order_id == cloid)
            {
                let mut o = st.open_orders.remove(pos);
                o.status = "CANCELED".into();
                st.all_orders.insert(cloid.clone(), o.clone());
                return (
                    200,
                    json!({
                        "orderId": o.order_id,
                        "symbol": o.symbol,
                        "clientOrderId": cloid,
                        "status": "CANCELED",
                        "executedQty": o.executed_qty,
                        "updateTime": 1_793_585_073_000u64,
                    }),
                );
            }
            (400, json!({"code": -2011, "msg": "Unknown order sent."}))
        }
        ("DELETE", "/fapi/v1/allOpenOrders") => {
            st.cancel_all_calls += 1;
            let sym = params.get("symbol").cloned().unwrap_or_default();
            let mut cancelled = Vec::new();
            st.open_orders.retain(|o| {
                if o.symbol == sym {
                    cancelled.push(o.clone());
                    false
                } else {
                    true
                }
            });
            for mut o in cancelled {
                o.status = "CANCELED".into();
                st.all_orders.insert(o.client_order_id.clone(), o.clone());
                if let Some(tx) = &st.user_stream_tx {
                    let _ = tx.send(
                        json!({
                            "e": "ORDER_TRADE_UPDATE",
                            "E": 1_793_585_074_000u64,
                            "T": 1_793_585_073_995u64,
                            "o": {
                                "s": o.symbol,
                                "c": o.client_order_id,
                                "S": o.side,
                                "o": "LIMIT",
                                "f": "GTC",
                                "q": o.qty,
                                "p": o.price,
                                "x": "CANCELED",
                                "X": "CANCELED",
                                "i": o.order_id,
                                "l": "0",
                                "z": o.executed_qty,
                                "L": "0",
                                "N": "USDT",
                                "n": "0",
                                "T": 1_793_585_073_995u64,
                                "t": 0,
                                "m": false
                            }
                        })
                        .to_string(),
                    );
                }
            }
            (
                200,
                json!({"code": 200, "msg": "The operation of cancel all open order is done."}),
            )
        }
        ("GET", "/fapi/v1/order") => {
            let cloid = params.get("origClientOrderId").cloned().unwrap_or_default();
            if let Some(o) = st.all_orders.get(&cloid) {
                return (
                    200,
                    json!({
                        "orderId": o.order_id,
                        "symbol": o.symbol,
                        "clientOrderId": o.client_order_id,
                        "status": o.status,
                        "origQty": o.qty,
                        "executedQty": o.executed_qty,
                        "updateTime": 1_793_585_075_000u64,
                    }),
                );
            }
            (400, json!({"code": -2013, "msg": "Order does not exist."}))
        }
        ("GET", "/fapi/v1/userTrades") => {
            let from_id: Option<u64> = params.get("fromId").and_then(|s| s.parse().ok());
            let filtered: Vec<Value> = st
                .trades
                .iter()
                .filter(|t| from_id.is_none_or(|fid| t["id"].as_u64().unwrap_or(0) >= fid))
                .cloned()
                .collect();
            (200, Value::Array(filtered))
        }
        _ => (404, json!({"code": -1000, "msg": format!("unhandled {method} {path}")})),
    }
}

fn wait_events(venue: &mut WorkerVenue, count: usize) -> Vec<OrderEvent> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut out = Vec::new();
    while out.len() < count && Instant::now() < deadline {
        out.extend(venue.poll());
        if out.len() < count {
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    assert!(
        out.len() >= count,
        "timed out waiting for {count} events, got {out:?}"
    );
    out
}

fn submit_req(id: &str, side: Side, price: f64, quantity: f64, post_only: bool) -> SubmitOrderRequest {
    SubmitOrderRequest {
        timestamp: 1_000,
        internal_order_id: InternalOrderId::from(id),
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from("BASED.BTCUSDTP"),
        side,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::Gtc,
        price,
        quantity,
        post_only,
        reference_price: None,
    }
}

fn cancel_req(id: &str, side: Side) -> CancelOrderRequest {
    CancelOrderRequest {
        timestamp: 2_000,
        internal_order_id: InternalOrderId::from(id),
        venue_order_id: None,
        actor_id: ActorId::from("quoter"),
        instrument: InstrumentId::from("BASED.BTCUSDTP"),
        side,
    }
}

#[test]
fn startup_checks_resting_orders_foreign_market_and_dead_man_switch() {
    let fake = FakeBased::start();
    // 1. Refuse startup if an order rests on another symbol.
    fake.state.lock().unwrap().open_orders.push(FakeOrder {
        order_id: 77,
        client_order_id: "other".into(),
        symbol: "ETHUSDT".into(),
        side: "BUY".into(),
        price: "1500".into(),
        qty: "1".into(),
        executed_qty: "0".into(),
        status: "NEW".into(),
    });
    let err = spawn_live_venue_with(fake.config(), fast_limits())
        .err()
        .expect("should refuse foreign resting order");
    assert!(err.to_string().contains("ETHUSDT"), "{err}");

    // 2. Cancel resting orders on our symbol, set leverage, and arm dead-man switch.
    {
        let mut st = fake.state.lock().unwrap();
        st.open_orders.clear();
        st.open_orders.push(FakeOrder {
            order_id: 88,
            client_order_id: "stale".into(),
            symbol: "BTCUSDT".into(),
            side: "BUY".into(),
            price: "48000".into(),
            qty: "0.001".into(),
            executed_qty: "0".into(),
            status: "NEW".into(),
        });
    }
    let (venue, def) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();
    assert_eq!(def.instrument, "BASED.BTCUSDTP");
    {
        let st = fake.state.lock().unwrap();
        assert_eq!(st.leverage_set, Some(("BTCUSDT".into(), 10)));
        assert!(st.open_orders.is_empty(), "startup should clear resting orders");
        assert!(st.cancel_all_calls >= 1);
        assert_eq!(st.countdown_calls.first(), Some(&("BTCUSDT".into(), 30_000)));
    }
    // Clean shutdown disarms dead-man switch and deletes listenKey.
    drop(venue);
    std::thread::sleep(Duration::from_millis(100));
    let st = fake.state.lock().unwrap();
    assert_eq!(st.countdown_calls.last(), Some(&("BTCUSDT".into(), 0)));
    assert_eq!(st.listen_key_deletes, 1);
}

#[test]
fn submit_fill_cancel_modify_and_post_only_reject_keeps_parent() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();

    // 1. Submit GTX buy, receive Accepted.
    venue
        .submit(submit_req("o1", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    let evs = wait_events(&mut venue, 1);
    assert!(matches!(&evs[0], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o1"));

    // 2. Partial fill on User Data Stream with fee in USDT.
    let cloid1 = fake.state.lock().unwrap().open_orders[0]
        .client_order_id
        .clone();
    let oid1 = fake.state.lock().unwrap().open_orders[0].order_id;
    fake.push_ws(json!({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1_793_585_072_100u64,
        "T": 1_793_585_072_095u64,
        "o": {
            "s": "BTCUSDT", "c": cloid1, "S": "BUY", "o": "LIMIT", "f": "GTX",
            "q": "0.002", "p": "48000", "x": "TRADE", "X": "PARTIALLY_FILLED",
            "i": oid1, "l": "0.001", "z": "0.001", "L": "48000",
            "N": "USDT", "n": "0.0072", "T": 1_793_585_072_095u64, "t": 9001, "m": true
        }
    }));
    let evs = wait_events(&mut venue, 1);
    assert!(matches!(
        &evs[0],
        OrderEvent::Filled {
            internal_order_id,
            price,
            quantity,
            fee_quote,
            liquidity: FillLiquidity::Passive,
            left_book: false,
            ..
        } if internal_order_id.as_str() == "o1"
            && (*price - 48000.0).abs() < 1e-9
            && (*quantity - 0.001).abs() < 1e-9
            && (*fee_quote - 0.0072).abs() < 1e-9
    ));

    // 3. Modify that would cross (-5022): Atlas keeps parent resting!
    fake.state.lock().unwrap().next_modify_error =
        Some((400, -5022, "Due to the order could not be executed as maker, the Post Only order will be rejected.".into()));
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("o1", Side::Buy),
            submit: submit_req("o2", Side::Buy, 48600.0, 0.001, true),
        })
        .unwrap();
    let evs = wait_events(&mut venue, 2);
    assert!(matches!(
        &evs[0],
        OrderEvent::CancelRejected { internal_order_id, reason: RejectReason::BatchRolledBack, .. }
            if internal_order_id.as_str() == "o1"
    ));
    assert!(matches!(
        &evs[1],
        OrderEvent::Rejected { internal_order_id, reason: RejectReason::PostOnlyWouldCross(_), .. }
            if internal_order_id.as_str() == "o2"
    ));

    // 4. Subsequent valid modify on still-resting o1 -> o3 succeeds (sends total qty 0.001 + 0.002 = 0.003).
    venue
        .replace(ReplaceOrderRequest {
            cancel: cancel_req("o1", Side::Buy),
            submit: submit_req("o3", Side::Buy, 48010.0, 0.002, true),
        })
        .unwrap();
    let evs = wait_events(&mut venue, 2);
    assert!(matches!(&evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o1"));
    assert!(matches!(&evs[1], OrderEvent::Accepted { internal_order_id, .. } if internal_order_id.as_str() == "o3"));
    assert_eq!(fake.state.lock().unwrap().open_orders[0].qty, "0.003");

    // 5. Cancel o3 via cancel_all.
    venue.cancel_all(vec![cancel_req("o3", Side::Buy)]).unwrap();
    let evs = wait_events(&mut venue, 1);
    assert!(matches!(&evs[0], OrderEvent::CancelAccepted { internal_order_id, .. } if internal_order_id.as_str() == "o3"));
}

#[test]
fn reconnect_recovery_settles_missed_fill_and_confirms_position() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();

    venue
        .submit(submit_req("o1", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    let _ = wait_events(&mut venue, 1);

    // While disconnected, o1 fills completely on Atlas and position becomes +0.002.
    {
        let mut st = fake.state.lock().unwrap();
        let mut o = st.open_orders.remove(0);
        o.executed_qty = "0.002".into();
        o.status = "FILLED".into();
        let oid = o.order_id;
        st.all_orders.insert(o.client_order_id.clone(), o);
        st.perp_position = "0.002".into();
        st.trades.push(json!({
            "id": 9100u64,
            "orderId": oid,
            "price": "48000",
            "qty": "0.002",
            "commission": "0.0144",
            "commissionAsset": "USDT",
            "maker": true,
            "time": 1_793_585_075_000u64,
        }));
    }
    // Trigger incomplete userStreamResync (c=false), which forces REST recovery.
    fake.push_ws(json!({
        "e": "userStreamResync",
        "E": 1_793_585_075_100u64,
        "r": "RECONNECT",
        "g": 1_793_585_074_000u64,
        "T": 1_793_585_075_050u64,
        "c": false
    }));

    let evs = wait_events(&mut venue, 1);
    assert!(matches!(
        &evs[0],
        OrderEvent::Filled { internal_order_id, quantity, left_book: true, .. }
            if internal_order_id.as_str() == "o1" && (*quantity - 0.002).abs() < 1e-9
    ));
    assert!(venue.check_health().is_ok());
}

#[test]
fn liquidation_event_is_fatal_and_sweeps_open_orders() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();

    venue
        .submit(submit_req("o1", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    let _ = wait_events(&mut venue, 1);

    fake.push_ws(json!({
        "e": "ORDER_TRADE_UPDATE",
        "E": 1_793_585_076_000u64,
        "T": 1_793_585_076_000u64,
        "o": {
            "s": "BTCUSDT", "c": "autoclose-99999", "S": "SELL", "o": "LIMIT", "f": "IOC",
            "q": "0.002", "p": "47000", "x": "TRADE", "X": "FILLED",
            "i": 99999, "l": "0.002", "z": "0.002", "L": "47000",
            "N": "USDT", "n": "0.04", "T": 1_793_585_076_000u64, "t": 9999, "m": false
        }
    }));

    let deadline = Instant::now() + Duration::from_secs(3);
    while venue.check_health().is_ok() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    let err = venue.check_health().unwrap_err();
    assert!(err.to_string().contains("liquidation"), "{err}");
    std::thread::sleep(Duration::from_millis(100));
    assert!(
        fake.state.lock().unwrap().open_orders.is_empty(),
        "fatal liquidation should sweep open orders"
    );
}

#[test]
fn dead_man_switch_refresh_failure_triggers_recovery() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_configured(
        fake.config(),
        fast_limits(),
        Duration::from_secs(3600),
        Duration::from_millis(60),
    )
    .unwrap();
    fake.state.lock().unwrap().fail_next_countdown = true;
    std::thread::sleep(Duration::from_millis(250));
    assert!(venue.check_health().is_ok());
    let calls = fake.state.lock().unwrap().countdown_calls.len();
    assert!(calls >= 2, "expected startup + re-arm countdown calls, got {calls}");
}

#[test]
fn every_request_is_timed_sent_or_not() {
    let fake = FakeBased::start();
    let (mut venue, _) = spawn_live_venue_with(fake.config(), fast_limits()).unwrap();

    // 1. Local reject (off-tick price) -> default timing (sent=false).
    venue
        .submit(submit_req("bad_tick", Side::Buy, 48000.5, 0.002, true))
        .unwrap();
    // 2. Sent submit -> sent=true.
    venue
        .submit(submit_req("good1", Side::Buy, 48000.0, 0.002, true))
        .unwrap();
    let _ = wait_events(&mut venue, 2);
    // 3. Sent cancel -> sent=true.
    venue.cancel(cancel_req("good1", Side::Buy)).unwrap();
    let _ = wait_events(&mut venue, 1);
    // 4. Local reject cancel (already terminal) -> sent=false.
    venue.cancel(cancel_req("good1", Side::Buy)).unwrap();
    let _ = wait_events(&mut venue, 1);

    let timings = wait_for_timings(&mut venue, 4);
    assert_eq!(
        timings,
        vec![
            ("bad_tick".into(), false),
            ("good1".into(), true),
            ("good1".into(), true),
            ("good1".into(), false),
        ]
    );

    // Also test disconnect recovery keeps session healthy.
    fake.drop_ws();
    std::thread::sleep(Duration::from_millis(150));
    assert!(venue.check_health().is_ok());
}
