use super::*;
use crate::mock_rpc::mock_rpc;
use std::sync::mpsc;

const CONTRACT: &str = "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD";
const EVENT_A: &str = "0x00000000000000000000000000000000000000000000000000000000000000a1";
const EVENT_B: &str = "0x00000000000000000000000000000000000000000000000000000000000000b2";
const MARKET: &str = "0x00000000000000000000000039fae95717cfd4bda22317f1c124660a166b6bec";

fn client(url: String) -> RpcTransport {
    // Public test key, used only against the in-process mock RPC server.
    let key = format!("{:064x}", 1);
    let config = RpcTransportConfig {
        rpc_url: url,
        private_key_hex: String::new(),
        fees: FeeCaps::fixed(10, 1),
        pending_timeout: Duration::from_secs(60),
    };
    let signer = EvmLocalSigner::from_private_key_hex(&key).unwrap();
    // Crystal's shape: either of two events, then the market, then the owner.
    let owner = address_topic(&signer.address_hex()).unwrap();
    let topics = LogTopics(vec![
        vec![EVENT_A.into(), EVENT_B.into()],
        vec![MARKET.into()],
        vec![owner],
    ]);
    let mut client = RpcTransport::unchecked(
        "Test",
        MONAD_CHAIN_ID,
        config,
        signer,
        CONTRACT.into(),
        topics,
    )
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
fn on_send_done(client: &mut RpcTransport) -> mpsc::Receiver<()> {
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
        "transactionIndex":"0x0","transactionHash":hash,"status":status,"logs":[],
        "effectiveGasPrice":"0x64"})
}

fn pending(after_block: u64, state: SendState) -> Pending {
    Pending {
        submitted: Instant::now(),
        after_block,
        gas_limit: 300_000,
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
    assert_eq!(SignedTransaction::new(raw, 0, 300_000).hash, hash);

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
    // Charged for its gas limit, not the gas it used.
    assert_eq!(client.gas_spent().wei(), 300_000 * 100);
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
    // A reverted transaction still pays for its gas.
    assert_eq!(client.gas_spent().wei(), 300_000 * 100);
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
    assert_eq!(client.gas_spent().wei(), 300_000 * 100);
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
    let filter = client.log_filter();
    let mut receipt = executed(&hash, 10, "0x1");
    receipt["logs"] = json!([{"address": CONTRACT,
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
    let filter = client.log_filter();
    let mut receipt = executed(&hash, 10, "0x1");
    receipt["logs"] = json!([{"address": CONTRACT,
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

/// The filter takes one value as a string, several as an array, and any as
/// null; a log matches when every constrained position does.
#[test]
fn log_topics_match_as_get_logs_filters() {
    let topics = LogTopics(vec![
        vec![EVENT_A.into(), EVENT_B.into()],
        vec![],
        vec![MARKET.into()],
    ]);
    assert_eq!(topics.to_json(), json!([[EVENT_A, EVENT_B], null, MARKET]));
    let upper = MARKET.to_ascii_uppercase().replace("0X", "0x");
    assert!(topics.matches(&json!([EVENT_B, "0x01", upper])));
    assert!(!topics.matches(&json!([EVENT_B, "0x01", EVENT_A])));
    assert!(!topics.matches(&json!([EVENT_B])));
    // Topic-0 alone, as Perpl filters.
    assert!(LogTopics(vec![vec![EVENT_A.into()]]).matches(&json!([EVENT_A, MARKET])));
}

/// The hash `client` gives its first send of `data`: signing is deterministic,
/// so a test can script the receipt before the send.
fn first_send_hash(data: Vec<u8>, gas_limit: u64) -> String {
    let client = client("http://127.0.0.1:1".into());
    let (max_fee_per_gas, max_priority_fee_per_gas) = client.fees.current();
    let transaction = Eip1559Transaction {
        chain_id: MONAD_CHAIN_ID,
        nonce: 0,
        max_priority_fee_per_gas,
        max_fee_per_gas,
        gas_limit,
        to: parse_contract_address(CONTRACT).unwrap(),
        value: 0,
        data,
    };
    SignedTransaction::new(
        client.signer.sign_eip1559(&transaction).unwrap(),
        0,
        gas_limit,
    )
    .hash
}

/// Startup cancels return once polling has their receipts, and nothing they
/// polled reaches the venue, which starts reading after them.
#[test]
fn startup_sends_wait_for_their_receipts() {
    let hash = first_send_hash(vec![1], 250_000);
    let (url, server) = mock_rpc(vec![
        (
            "eth_sendRawTransactionSync",
            json!({"result": executed(&hash, 10, "0x1")}),
        ),
        ("eth_blockNumber", json!({"result":"0xb"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
        ("eth_getBlockByNumber", header(11)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client
        .send_and_await_receipts(vec![(vec![1], 250_000)])
        .unwrap();
    assert!(client.pending.is_empty());
    assert_eq!(client.next_block, 11);
    server.join().unwrap();
}

/// Poll with reads off the thread until a poll finishes, waiting for a wake
/// between runs; returns that poll's result and how many runs waited.
fn poll_until_finished(
    client: &mut RpcTransport,
    done: &mpsc::Receiver<()>,
) -> (Result<Vec<ChainReceipt>>, usize) {
    let finished = client.reader.as_ref().unwrap().polls_finished();
    let mut waits = 0;
    loop {
        let polled = client.poll();
        if client.reader.as_ref().unwrap().polls_finished() > finished {
            return (polled, waits);
        }
        // A waiting run changes nothing and comes back soon.
        assert!(polled.unwrap().is_empty());
        assert!(client.behind());
        waits += 1;
        wait(done);
    }
}

/// With reads off the thread, each run stops at the first read not yet
/// answered, and the run that has every answer returns what a blocking poll
/// would.
#[test]
fn reads_off_the_thread_return_what_a_blocking_poll_does() {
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
    let done = on_send_done(&mut client);
    client.read_off_thread().unwrap();
    client.pending.insert(
        hash.clone(),
        pending(9, SendState::Executed(executed(&hash, 10, "0x1"))),
    );
    let (polled, waits) = poll_until_finished(&mut client, &done);
    let receipts = polled.unwrap();
    assert_eq!(waits, 7, "one wait per read");
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].transaction_hash, hash);
    assert!(client.pending.is_empty());
    assert_eq!(client.next_block, 12);
    assert!(!client.behind());
    server.join().unwrap();
}

/// A send made while a poll waits for an answer is in flight when the poll
/// runs again, so polling stops before any block it could land in, as it
/// does for a send made before the poll.
#[test]
fn a_send_while_a_poll_waits_holds_polling_before_its_block() {
    let (send_url, send_server) = mock_rpc(vec![(
        "eth_sendRawTransactionSync",
        json!({"result": null}),
    )]);
    let (url, server) = mock_rpc(vec![("eth_blockNumber", json!({"result":"0xc"}))]);
    let mut client = client(send_url);
    client.rpc = JsonRpc::new(url, None).unwrap();
    let done = on_send_done(&mut client);
    client.read_off_thread().unwrap();

    assert!(client.poll().unwrap().is_empty());
    wait(&done);
    // The head has been answered but not yet taken in by a poll.
    client.send(vec![1], 300_000).unwrap();
    assert!(client.poll().unwrap().is_empty());
    assert_eq!(client.reader.as_ref().unwrap().polls_finished(), 1);
    assert_eq!(client.head, 12);
    assert_eq!(
        client.next_block, 10,
        "nothing past the send's block loaded"
    );
    server.join().unwrap();
    send_server.join().unwrap();
}

/// A failed read fails that poll, leaving the cursor in place, and the next
/// poll asks again rather than reuse it.
#[test]
fn a_failed_read_fails_only_its_poll() {
    let (url, server) = mock_rpc(vec![
        (
            "eth_blockNumber",
            json!({"error":{"code":-32000,"message":"unavailable"}}),
        ),
        ("eth_blockNumber", json!({"result":"0xa"})),
        ("eth_getBlockByNumber", header(10)),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    let done = on_send_done(&mut client);
    client.read_off_thread().unwrap();
    let (polled, waits) = poll_until_finished(&mut client, &done);
    assert!(polled.is_err());
    assert_eq!(waits, 1);
    assert_eq!(client.next_block, 10);
    let (polled, waits) = poll_until_finished(&mut client, &done);
    assert!(polled.unwrap().is_empty());
    assert_eq!(waits, 3);
    assert_eq!(client.next_block, 10);
    server.join().unwrap();
}
