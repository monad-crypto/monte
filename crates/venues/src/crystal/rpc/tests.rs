use super::*;
use crate::mock_rpc::mock_rpc;
use std::sync::mpsc;

fn client(url: String) -> CrystalRpcTransport {
    // Public test key, used only against the in-process mock RPC server.
    let key = format!("{:064x}", 1);
    let config = CrystalRpcConfig {
        rpc_url: url,
        private_key_hex: String::new(),
        router_address: super::super::DEFAULT_ROUTER.into(),
        fees: FeeCaps::fixed(10, 1),
        pending_timeout: Duration::from_secs(60),
    };
    let signer = EvmLocalSigner::from_private_key_hex(&key).unwrap();
    let mut client =
        CrystalRpcTransport::unchecked(config, signer, super::super::MON_USDC_MARKET.into())
            .unwrap();
    client.sender.start_nonces_at(0);
    client.head = 9;
    client.next_block = 10;
    // Polling tests script only their own calls; the outside-sender check
    // has its own tests.
    client.last_outside_sender_check = Some(Instant::now());
    client
}

/// Report each finished send on a channel, so a test can wait for it.
fn on_send_done(client: &mut CrystalRpcTransport) -> mpsc::Receiver<()> {
    let (done_tx, done_rx) = mpsc::channel();
    let done_tx = std::sync::Mutex::new(done_tx);
    client.on_send_done(std::sync::Arc::new(move || {
        let _ = done_tx.lock().unwrap().send(());
    }));
    done_rx
}

fn wait(done: &mpsc::Receiver<()>) {
    done.recv_timeout(Duration::from_secs(10)).unwrap();
}

fn block_hash(block: u64) -> String {
    format!("0x{:064x}", 0xb000 + block)
}

fn header(block: u64) -> Value {
    json!({"result":{"hash":block_hash(block),"parentHash":block_hash(block - 1),"timestamp":"0x64"}})
}

fn executed(hash: &str, block: u64, status: &str) -> Value {
    json!({"blockNumber":format!("0x{block:x}"),"blockHash":block_hash(block),
        "transactionIndex":"0x0","transactionHash":hash,"status":status,"logs":[]})
}

fn pending(after_block: u64, state: SendState) -> Pending {
    Pending {
        submitted: Instant::now(),
        after_block,
        state,
    }
}

/// The send's own receipt is applied as soon as polling reaches its block,
/// with no confirmations, and the send is timed.
#[test]
fn a_sync_receipt_is_returned_once_polling_reaches_its_block() {
    let (url, server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"result": null}),
    )]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    let hash = client.send(vec![1], 300_000).unwrap();
    wait(&done);
    let params = server.join().unwrap();
    let raw = crate::evm::hex::decode_hex_data(params[0][0].as_str().unwrap()).unwrap();
    assert_eq!(SignedTransaction::new(raw, 0).hash, hash);

    // The send went unanswered, so polling asks for the receipt by hash.
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        (
            "eth_getTransactionReceipt",
            json!({"result": executed(&hash, 10, "0x1")}),
        ),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        // The head block's empty answer waits for the next block.
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, hash);
    assert!(receipts[0].success);
    assert!(client.pending.is_empty());
    assert_eq!(client.next_block, 11);
    let timings = client.send_timings();
    assert_eq!(timings.len(), 1);
    assert_eq!(timings[0].0, hash);
    assert!(timings[0].1.rpc_submit_start_ts.is_some());
    server.join().unwrap();
}

#[test]
fn a_receipt_from_the_send_needs_no_receipt_call() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::InFlight));
    client
        .sent_tx
        .send(Sent {
            hash: hash.clone(),
            outcome: SendOutcome::Receipt(executed(&hash, 10, "0x0")),
            timing: ActionLifecycleTimestamps::default(),
        })
        .unwrap();
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert!(!receipts[0].success);
    assert!(client.pending.is_empty());
    server.join().unwrap();
}

/// A node may answer the send with a partial receipt; polling then asks for
/// the full one rather than misplace the transaction in its block.
#[test]
fn a_partial_sync_receipt_is_fetched_in_full() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xb"})),
        (
            "eth_getTransactionReceipt",
            json!({"result": executed(&hash, 10, "0x1")}),
        ),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        // The head block's empty answer waits for the next block.
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::InFlight));
    client
        .sent_tx
        .send(Sent {
            hash: hash.clone(),
            outcome: SendOutcome::Receipt(
                json!({"transactionHash": hash, "blockNumber": "0xa", "blockHash": block_hash(10)}),
            ),
            timing: ActionLifecycleTimestamps::default(),
        })
        .unwrap();
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert!(receipts[0].success);
    server.join().unwrap();
}

/// A node answers `[]` for a block hash it does not have, so an empty answer
/// for the head block waits for the next one.
#[test]
fn empty_logs_are_trusted_only_behind_the_head() {
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xa"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    // Nothing to retry soon: the next block or a returned send moves it on.
    assert!(!client.behind());
    server.join().unwrap();
}

/// Our own receipt has logs in a block, so a node answering `[]` for it has not
/// caught up, however far behind the head the block is.
#[test]
fn a_block_missing_our_own_logs_is_retried() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    let filter = client.log_filter().unwrap();
    let mut receipt = executed(&hash, 10, "0x1");
    receipt["logs"] = json!([{"address": super::super::DEFAULT_ROUTER,
        "topics": [filter[0][1], filter[1], filter[2]]}]);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::Executed(receipt)));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    assert!(client.pending.contains_key(&hash));
    assert!(client.behind());
    server.join().unwrap();
}

/// Our receipt's other router events (here another owner's) are not in the
/// filtered answer, so they do not make an empty one suspect.
#[test]
fn our_unfiltered_logs_do_not_hold_polling() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(12)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    let filter = client.log_filter().unwrap();
    let mut receipt = executed(&hash, 10, "0x1");
    receipt["logs"] = json!([{"address": super::super::DEFAULT_ROUTER,
        "topics": [filter[0][1], filter[1], format!("0x{:064x}", 9)],
        "data": "0x", "logIndex": "0x0"}]);
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::Executed(receipt)));
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert_eq!(client.next_block, 12);
    server.join().unwrap();
}

/// The node that ran the send saw a different block at that height: ask for the
/// receipt again instead of stopping on the mismatch.
#[test]
fn a_receipt_from_another_block_at_its_height_is_refetched() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
    ]);
    let mut client = client(url);
    let mut receipt = executed(&hash, 10, "0x1");
    receipt["blockHash"] = json!("0xreplaced");
    client
        .pending
        .insert(hash.clone(), pending(9, SendState::Executed(receipt)));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    assert!(matches!(
        client.pending[&hash].state,
        SendState::Unconfirmed
    ));
    assert!(client.behind());
    server.join().unwrap();
}

#[test]
fn a_block_the_node_has_not_seen_is_retried() {
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", json!({"result": null})),
    ]);
    let mut client = client(url);
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 10);
    assert!(client.behind());
    server.join().unwrap();
}

/// A transaction still in flight lands after the block that was newest when it
/// was signed. Polling stops there, so another user's fill in a later block
/// cannot be applied ahead of it.
#[test]
fn polling_stops_before_blocks_a_send_in_flight_could_land_in() {
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client
        .pending
        .insert(format!("0x{:064x}", 7), pending(10, SendState::InFlight));
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 11);
    // The send wakes the worker when it returns; nothing to load meanwhile.
    assert!(!client.behind());

    // Already at that block: load nothing until the send returns.
    let (url, server_2) = mock_rpc(vec![
        ("eth_getBlockByNumber", header(10)),
        ("eth_blockNumber", json!({"result":"0xc"})),
    ]);
    client.rpc = JsonRpc::new(url, None).unwrap();
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.next_block, 11);
    server.join().unwrap();
    server_2.join().unwrap();
}

/// A node behind a load balancer can lag the node that ran the send.
#[test]
fn a_receipt_past_the_head_waits_and_polling_comes_back_soon() {
    let hash = format!("0x{:064x}", 7);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xa"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client.pending.insert(
        hash.clone(),
        pending(10, SendState::Executed(executed(&hash, 11, "0x1"))),
    );
    assert!(client.poll().unwrap().is_empty());
    assert!(client.pending.contains_key(&hash));
    assert!(client.behind());
    server.join().unwrap();
}

#[test]
fn an_unconfirmed_send_times_out() {
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xa"})),
        ("eth_getTransactionReceipt", json!({"result":null})),
    ]);
    let mut client = client(url);
    client.config.pending_timeout = Duration::from_millis(1);
    let mut late = pending(9, SendState::Unconfirmed);
    late.submitted = Instant::now() - Duration::from_secs(1);
    client.pending.insert(format!("0x{:064x}", 7), late);
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains("timed out"), "{error}");
    server.join().unwrap();
}

/// Two sends in a row, as when cancelling both sides, take consecutive local
/// nonces. Neither asks the node for its pending count, which can lag the
/// first send; the script fails if either does.
#[test]
fn back_to_back_sends_use_the_local_sequence() {
    let (url, server) = mock_rpc(vec![
        ("eth_sendRawTransactionSync", json!({"result":{}})),
        ("eth_sendRawTransactionSync", json!({"result":{}})),
    ]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    let first = client.send(vec![1], 300_000).unwrap();
    let second = client.send(vec![2], 300_000).unwrap();
    wait(&done);
    wait(&done);
    assert_ne!(first, second);
    assert_eq!(client.sender.issued_end(), Some(2));
    server.join().unwrap();
}

#[test]
fn a_node_nonce_error_stops_the_transport() {
    let (url, server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"error":{"code":-32000,"message":"nonce too low"}}),
    )]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    client.send(vec![1], 300_000).unwrap();
    wait(&done);
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains(OUTSIDE_SENDER), "{error}");
    assert!(client.pending.is_empty(), "nothing was sent");
    assert!(client.fault().is_some());
    // Later sends stop without touching the node.
    assert!(client.send(vec![2], 300_000).is_err());
    server.join().unwrap();
}

#[test]
fn any_other_refusal_also_stops_the_transport() {
    let (url, server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"error":{"code":-32000,"message":"insufficient funds"}}),
    )]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    client.send(vec![1], 300_000).unwrap();
    wait(&done);
    assert_eq!(client.send_timings().len(), 1);
    let fault = client.fault().unwrap().to_string();
    assert!(fault.contains("insufficient funds"), "{fault}");
    server.join().unwrap();
}

#[test]
fn a_confirmed_nonce_past_our_sequence_stops_polling() {
    let (url, server) = mock_rpc(vec![("eth_getTransactionCount", json!({"result":"0x6"}))]);
    let mut client = client(url);
    client.sender.start_nonces_at(5);
    client.last_outside_sender_check = None;
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains(OUTSIDE_SENDER), "{error}");
    assert!(client.fault().is_some());
    server.join().unwrap();
}

/// A node behind on our own transactions reports a lower count; that is lag,
/// not another sender.
#[test]
fn a_lagging_confirmed_nonce_is_not_an_outside_sender() {
    let (url, server) = mock_rpc(vec![("eth_getTransactionCount", json!({"result":"0x3"}))]);
    let mut client = client(url);
    client.sender.start_nonces_at(5);
    client.last_outside_sender_check = None;
    client.check_outside_sender().unwrap();
    assert!(client.fault().is_none());
    server.join().unwrap();
}

#[test]
fn poll_failure_does_not_advance_the_block_cursor() {
    let hash_a = format!("0x{:064x}", 10);
    let hash_b = format!("0x{:064x}", 11);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xd"})),
        (
            "eth_getBlockByNumber",
            json!({"result":{"hash":hash_a,"timestamp":"0x64"}}),
        ),
        ("eth_getLogs", json!({"result":[]})),
        (
            "eth_getBlockByNumber",
            json!({"result":{"hash":hash_b,"parentHash":hash_a,"timestamp":"0x65"}}),
        ),
        (
            "eth_getLogs",
            json!({"error":{"code":-32000,"message":"temporary failure"}}),
        ),
    ]);
    let mut client = client(url);
    let error = client.poll().unwrap_err();
    assert!(error.to_string().contains("temporary failure"), "{error}");
    assert_eq!(client.next_block, 10);
    assert!(client.anchor.is_none());
    server.join().unwrap();
}

#[test]
fn a_reorg_stops_before_loading_new_events() {
    let (url, server) = mock_rpc(vec![(
        "eth_getBlockByNumber",
        json!({"result":{"hash":"0xchanged"}}),
    )]);
    let mut client = client(url);
    client.anchor = Some((9, "0xoriginal".into()));
    assert!(client.poll().is_err());
    assert_eq!(client.next_block, 10);
    server.join().unwrap();
}

fn word(value: u128) -> String {
    format!("{value:064x}")
}

fn address_word(address: &str) -> String {
    format!("{:0>64}", address.trim_start_matches("0x"))
}

/// `getMarket` decodes by position: quote token, base token, market type, then
/// scale factor, tick, max price, and min size at words 5 to 8.
#[test]
fn fetches_market_parameters_from_the_router() {
    let quote = "0x00000000000000000000000000000000000000aa";
    let base = "0x00000000000000000000000000000000000000bb";
    let mut words = vec![
        address_word(quote),
        address_word(base),
        word(1),
        word(0),
        word(0),
        word(1_000_000_000_000_000_000_000),
        word(1),
        word(1_000_000_000_000_000),
        word(5_000_000),
    ];
    words.resize(14, word(0));
    let (url, server) = mock_rpc(vec![
        (
            "eth_call",
            json!({"result": format!("0x{}", words.concat())}),
        ),
        ("eth_call", json!({"result": format!("0x{}", word(6))})),
        ("eth_call", json!({"result": format!("0x{}", word(18))})),
    ]);

    let params = CrystalMarketParams::fetch(
        &url,
        super::super::DEFAULT_ROUTER,
        super::super::MON_USDC_MARKET,
        InstrumentId::from("CRYSTAL.MONUSDC"),
    )
    .unwrap();

    assert_eq!(params.quote_decimals, 6);
    assert_eq!(params.base_decimals, 18);
    assert_eq!(params.market_type, 1);
    assert_eq!(params.scale_factor, 1_000_000_000_000_000_000_000);
    assert_eq!(params.tick_size, 1);
    assert_eq!(params.max_price, 1_000_000_000_000_000);
    assert_eq!(params.min_size, 5_000_000);
    let calls = server.join().unwrap();
    // The decimals reads go to the token contracts the market names.
    assert_eq!(calls[1][0]["to"], quote);
    assert_eq!(calls[2][0]["to"], base);
}
