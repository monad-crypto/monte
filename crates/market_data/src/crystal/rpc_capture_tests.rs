use super::*;
use serde_json::Value;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

fn fixture() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/crystal_event_book.json"
    ))
    .unwrap()
}
fn hash(block: u64) -> String {
    format!("0x{block:064x}")
}
fn number(value: &Value) -> u64 {
    parse_hex_u64(value.as_str().unwrap()).unwrap()
}
fn closing(f: &Value, block: u64) -> &Value {
    f["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|b| b["offset"].as_u64().unwrap() <= block.saturating_sub(1000))
        .unwrap()
}

struct Server {
    url: String,
    calls: Arc<Mutex<Vec<Value>>>,
    stopped: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Server {
    fn start(fault: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let stopped = Arc::new(AtomicBool::new(false));
        let (requests, stop) = (calls.clone(), stopped.clone());
        let thread = std::thread::spawn(move || {
            let f = fixture();
            let mut heads = 0;
            for stream in listener.incoming() {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                let mut stream = stream.unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                    .unwrap();
                let mut reader = BufReader::new(&mut stream);
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" {
                        break;
                    }
                    if let Some(v) = line.to_lowercase().strip_prefix("content-length:") {
                        length = v.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let request: Value = serde_json::from_slice(&body).unwrap();
                requests.lock().unwrap().push(request.clone());
                let p = &request["params"];
                let result = match request["method"].as_str().unwrap() {
                    "eth_blockNumber" => {
                        heads += 1;
                        // Grow the confirmed head in small steps, across batch boundaries.
                        json!(to_hex_quantity((999 + heads * 7 + 2).min(1212)))
                    }
                    "eth_getBlockByNumber" => {
                        let n = number(&p[0]);
                        json!({"number":to_hex_quantity(n), "hash":hash(n),
                            "parentHash":hash(if fault == "parent" && n == 1007 { 0 } else { n - 1 }),
                            "timestamp":to_hex_quantity(f["start_ns"].as_u64().unwrap()/1_000_000_000 + n - 1000)})
                    }
                    "eth_getLogs" => {
                        assert_eq!(
                            p[0]["topics"][0],
                            json!([trade_topic(), orders_topic(), fill_topic()])
                        );
                        let n = number(&p[0]["blockHash"]);
                        let mut logs = f["blocks"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|b| b["offset"].as_u64() == Some(n - 1000))
                            .map(|b| b["logs"].as_array().unwrap().clone())
                            .unwrap_or_default();
                        for l in &mut logs {
                            l["blockHash"] = json!(hash(n));
                        }
                        if fault == "duplicate" && !logs.is_empty() {
                            logs.push(logs[0].clone());
                        }
                        if fault == "log_hash" && !logs.is_empty() {
                            logs[0]["blockHash"] = json!(hash(0));
                        }
                        json!(logs)
                    }
                    "eth_call" => {
                        assert_eq!(p[1]["requireCanonical"], true);
                        let n = number(&p[1]["blockHash"]);
                        let data = p[0]["data"].as_str().unwrap();
                        match &data[..10] {
                            "0x2dd48909" => json!(format!("0x{:064x}", 0)),
                            "0xf210d087" => json!(format!("0x{:064x}", 10000)),
                            "0xe38d6b5c" => json!(format!("0x{:064x}", 1_000_000_000)),
                            "0x46ae1cd4" => {
                                assert_eq!(n, 999);
                                let ascending =
                                    u64::from_str_radix(&data[74..138], 16).unwrap() as usize;
                                let levels = f["seed"][ascending].as_array().unwrap();
                                let mut raw = format!("0x{:064x}{:064x}", 32, levels.len() * 32);
                                for level in levels {
                                    raw += &format!(
                                        "{:032x}{:032x}",
                                        level[0].as_str().unwrap().parse::<u128>().unwrap(),
                                        level[1].as_str().unwrap().parse::<u128>().unwrap()
                                    );
                                }
                                json!(raw)
                            }
                            _ => {
                                let market: super::super::CrystalMarket =
                                    serde_json::from_value(f["config"]["markets"][0].clone())
                                        .unwrap();
                                assert_eq!(data, snapshot_call(&market).unwrap());
                                closing(
                                    &f,
                                    if fault == "snapshot" && n > 999 {
                                        1000
                                    } else {
                                        n
                                    },
                                )["snapshot"]
                                    .clone()
                            }
                        }
                    }
                    method => panic!("unexpected method {method}"),
                };
                let body = json!({"jsonrpc":"2.0", "id":1, "result":result}).to_string();
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
            }
        });
        Self {
            url: format!("http://{address}"),
            calls,
            stopped,
            thread: Some(thread),
        }
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.url.trim_start_matches("http://"));
        self.thread.take().unwrap().join().unwrap();
    }
}
fn records(root: &Path) -> Vec<Value> {
    let mut result = Vec::new();
    if !root.exists() {
        return result;
    }
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            result.extend(records(&path));
        } else if path.extension().is_some_and(|e| e == "avro") {
            for value in apache_avro::Reader::new(std::fs::File::open(path).unwrap()).unwrap() {
                if let apache_avro::types::Value::Record(fields) = value.unwrap() {
                    if let apache_avro::types::Value::String(payload) =
                        &fields.iter().find(|(name, _)| name == "payload").unwrap().1
                    {
                        result.push(serde_json::from_str(payload).unwrap());
                    }
                }
            }
        }
    }
    result.sort_by_key(|v| v["block_number"].as_u64().unwrap());
    result
}
async fn capture(fault: &'static str) -> (Result<()>, Vec<Value>, Server) {
    let server = Server::start(fault);
    let rpc = EvmRpcClient::new(server.url.clone(), None, 5).unwrap();
    let root = std::env::temp_dir().join(format!(
        "crystal-rpc-{}-{}",
        std::process::id(),
        server.url.rsplit(':').next().unwrap()
    ));
    let config = serde_json::from_value(fixture()["config"].clone()).unwrap();
    let result = run(
        &rpc,
        &config,
        &root,
        &Schema::parse_str(super::super::archive::SCHEMA).unwrap(),
        CaptureOptions {
            next: 1000,
            end: Some(1210),
            follow: true,
            confirmations: 2,
            batch: 7,
            events: true,
            verify_blocks: 50,
        },
    )
    .await;
    let output = records(&root);
    if root.exists() {
        std::fs::remove_dir_all(root).unwrap();
    }
    (result, output, server)
}

#[tokio::test]
async fn follows_incremental_events_with_one_full_seed() {
    let (result, output, server) = capture("").await;
    result.unwrap();
    assert_eq!(output.len(), 211);
    let f = fixture();
    for (offset, record) in output.iter().enumerate() {
        let n = 1000 + offset as u64;
        assert_eq!(record["block_number"], n);
        assert_eq!(record["block_hash"], hash(n));
        assert_eq!(record["snapshot"], closing(&f, n)["snapshot"]);
        let expected: Vec<_> = f["blocks"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|b| b["offset"].as_u64() == Some(offset as u64))
            .flat_map(|b| b["logs"].as_array().unwrap())
            .filter(|l| l["topics"][0] == trade_topic())
            .collect();
        let trades = record["trades"].as_array().unwrap();
        assert_eq!(trades.len(), expected.len());
        for (actual, expected) in trades.iter().zip(expected) {
            assert_eq!(actual["data"], expected["data"]);
        }
    }
    let calls = server.calls.lock().unwrap();
    let eth_calls: Vec<_> = calls.iter().filter(|r| r["method"] == "eth_call").collect();
    // Three market parameters, two full sides, one seed snapshot, four checks.
    assert_eq!(eth_calls.len(), 10);
    assert_eq!(
        eth_calls
            .iter()
            .filter(|r| number(&r["params"][1]["blockHash"]) == 999)
            .count(),
        6
    );
    assert_eq!(
        number(&eth_calls.last().unwrap()["params"][1]["blockHash"]),
        1210
    );
}

#[tokio::test]
async fn stops_before_publishing_invalid_events_or_broken_chain() {
    for (fault, message, last_published) in [
        ("parent", "chain changed", 1006),
        ("duplicate", "duplicate Crystal log", 1006),
        ("log_hash", "log block hash mismatch", 1006),
        ("snapshot", "differs from RPC", 1048),
    ] {
        let (result, output, _server) = capture(fault).await;
        assert!(result.unwrap_err().to_string().contains(message), "{fault}");
        assert_eq!(
            output.last().unwrap()["block_number"],
            last_published,
            "{fault}"
        );
    }
}
