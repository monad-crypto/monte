use super::*;
use crate::mock_rpc::mock_rpc;

fn client(url: String) -> CrystalRpcTransport {
    // Public test key, used only against the in-process mock RPC server.
    let key = format!("{:064x}", 1);
    let rpc = JsonRpc::new(url.clone(), None).unwrap();
    let fees = FeeCaps::fixed(10, 1);
    CrystalRpcTransport {
        fees: GasFees::start(fees, &rpc).unwrap(),
        rpc,
        config: CrystalRpcConfig {
            rpc_url: url,
            private_key_hex: String::new(),
            router_address: super::super::DEFAULT_ROUTER.into(),
            confirmations: 2,
            gas_limit_cap: 100_000,
            fees,
            pending_timeout: Duration::from_secs(60),
        },
        signer: EvmLocalSigner::from_private_key_hex(&key).unwrap(),
        market: super::super::MON_USDC_MARKET.into(),
        nonces: NonceSequence::starting_at(0),
        next_block: 10,
        anchor: None,
        pending: HashMap::new(),
        uncertain_send: None,
        fault: None,
        // Polling tests script only their own calls; the outside-sender check
        // has its own tests.
        last_outside_sender_check: Some(Instant::now()),
    }
}

#[test]
fn ambiguous_broadcast_reserves_nonce_and_does_not_report_rejection() {
    let (url, server) = mock_rpc(vec![
        ("eth_estimateGas", json!({"result":"0x5208"})),
        (
            "eth_sendRawTransaction",
            json!({"error":{"code":-32000,"message":"upstream timeout"}}),
        ),
    ]);
    let mut client = client(url);
    let hash = client.send(vec![1, 2, 3, 4]).unwrap();
    assert_eq!(hash.len(), 66);
    assert_eq!(client.nonces.issued_end(), Some(1));
    assert!(client.pending.contains_key(&hash));
    assert_eq!(client.uncertain_send, Some(hash));
    assert!(client.send(vec![1, 2, 3, 4]).is_err());
    server.join().unwrap();
}

#[test]
fn preflight_revert_never_broadcasts_or_reserves_nonce() {
    let (url, server) = mock_rpc(vec![(
        "eth_estimateGas",
        json!({"error":{"code":3,"message":"execution reverted"}}),
    )]);
    let mut client = client(url);
    assert!(client.send(vec![1]).is_err());
    assert_eq!(client.nonces.issued_end(), Some(0));
    assert!(client.pending.is_empty());
    server.join().unwrap();
}

/// Two sends in a row, as when cancelling both sides, take consecutive local
/// nonces. Neither asks the node for its pending count, which can lag the
/// first broadcast; the script fails if either does.
#[test]
fn back_to_back_sends_use_the_local_sequence() {
    let (url, server) = mock_rpc(vec![
        ("eth_estimateGas", json!({"result":"0x5208"})),
        ("eth_sendRawTransaction", json!({"result":"0x00"})),
        ("eth_estimateGas", json!({"result":"0x5208"})),
        ("eth_sendRawTransaction", json!({"result":"0x00"})),
    ]);
    let mut client = client(url);
    let first = client.send(vec![1]).unwrap();
    // The scripted node does not echo hashes; treat the first as acknowledged.
    client.uncertain_send = None;
    let second = client.send(vec![2]).unwrap();
    assert_ne!(first, second);
    assert_eq!(client.nonces.issued_end(), Some(2));
    server.join().unwrap();
}

#[test]
fn a_node_nonce_error_stops_the_transport() {
    let (url, server) = mock_rpc(vec![
        ("eth_estimateGas", json!({"result":"0x5208"})),
        (
            "eth_sendRawTransaction",
            json!({"error":{"code":-32000,"message":"nonce too low"}}),
        ),
    ]);
    let mut client = client(url);
    let error = client.send(vec![1]).unwrap_err();
    assert!(error.to_string().contains(OUTSIDE_SENDER), "{error}");
    assert!(client.pending.is_empty(), "nothing was broadcast");
    assert!(client.uncertain_send.is_none());
    assert!(client.fault().is_some());
    // Later sends stop without touching the node.
    assert!(client.send(vec![2]).is_err());
    server.join().unwrap();
}

#[test]
fn a_confirmed_nonce_past_our_sequence_stops_polling() {
    let (url, server) = mock_rpc(vec![("eth_getTransactionCount", json!({"result":"0x6"}))]);
    let mut client = client(url);
    client.nonces = NonceSequence::starting_at(5);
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
    client.nonces = NonceSequence::starting_at(5);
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
fn confirmed_revert_is_returned_and_pending_hash_is_removed() {
    let hash = format!("0x{:064x}", 10);
    let tx = format!("0x{:064x}", 999);
    let (url, server) = mock_rpc(vec![
        ("eth_blockNumber", json!({"result":"0xc"})),
        (
            "eth_getTransactionReceipt",
            json!({"result":{"blockNumber":"0xa","blockHash":hash,
            "transactionIndex":"0x0","transactionHash":tx,"status":"0x0","logs":[]}}),
        ),
        (
            "eth_getBlockByNumber",
            json!({"result":{"hash":hash,"timestamp":"0x64"}}),
        ),
        ("eth_getLogs", json!({"result":[]})),
    ]);
    let mut client = client(url);
    client.pending.insert(
        tx.clone(),
        Pending {
            submitted: Instant::now(),
        },
    );
    client.uncertain_send = Some(tx.clone());
    let receipts = client.poll().unwrap();
    assert_eq!(receipts.len(), 1);
    assert!(!receipts[0].success);
    assert_eq!(receipts[0].transaction_hash, tx);
    assert_eq!(client.next_block, 11);
    assert!(client.pending.is_empty());
    assert!(client.uncertain_send.is_none());
    server.join().unwrap();
}

#[test]
fn confirmed_reorg_stops_before_loading_new_events() {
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
