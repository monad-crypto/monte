use super::*;
use crate::evm_rpc::to_hex_quantity;
use crate::onchain::{BlockRef, OnchainVenue};
use crate::replay::canonical_market_data_config_path;
use serde_json::Value as JsonValue;

/// Mainnet MON, whose decimals the walk scales its raw prices and lots by.
fn mon() -> MarketConfig {
    MarketConfig {
        id: 10,
        symbol: "MONAUSDP".to_string(),
        price_decimals: 6,
        size_decimals: 0,
    }
}

/// One ABI word holding `value`.
fn word(value: u128) -> Vec<u8> {
    let mut word = vec![0; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

/// A `getOrdersAtPriceLevel` return: the array offset and this page's count,
/// then the array, padded to `capacity` the way the contract pads it.
fn level_return(orders: &[[u128; ORDER_WORDS]], capacity: usize) -> Vec<u8> {
    let mut data: Vec<u8> = Vec::new();
    data.extend(word(64));
    data.extend(word(orders.len() as u128));
    data.extend(word(capacity as u128));
    for order in orders {
        for field in order {
            data.extend(word(*field));
        }
    }
    for _ in orders.len()..capacity {
        data.extend(vec![0; 32 * ORDER_WORDS]);
    }
    data
}

/// `[accountId, orderType, priceONS, lotLNS, recycleFee, expiryBlock,
///   leverage, orderId, prevOrderId, nextOrderId, maxNegPnl]`
fn order_words(
    account_id: u128,
    order_type: u128,
    lot: u128,
    expiry: u128,
    order_id: u128,
    next_order_id: u128,
) -> [u128; ORDER_WORDS] {
    [
        account_id,
        order_type,
        21_000,
        lot,
        0,
        expiry,
        100,
        order_id,
        0,
        next_order_id,
        300,
    ]
}

#[test]
fn a_level_page_reads_only_the_orders_the_page_filled() {
    // The array comes back padded to `ordersPerPage`; reading past the
    // reported count would seed the book with zeroed slots.
    let data = level_return(
        &[
            order_words(25, 0, 100, 0, 7, 9),
            order_words(26, 1, 200, 5_000, 9, 0),
        ],
        200,
    );
    let price = BigUint::from(21_000u64);
    let first = walked_order(&data, 3, &price).unwrap().unwrap();
    let second = walked_order(&data, 3 + ORDER_WORDS, &price)
        .unwrap()
        .unwrap();
    let padding = walked_order(&data, 3 + 2 * ORDER_WORDS, &price).unwrap();

    assert_eq!((first.account_id, first.order_id), (25, 7));
    assert_eq!(
        (first.side, first.order_type),
        (BookSide::Buy, OrderType::OpenLong)
    );
    assert_eq!(first.lot_raw, BigUint::from(100u64));
    // Zero is how the contract writes "no expiry", not block zero.
    assert_eq!(first.expiry_block, None);
    assert_eq!(first.next_order_id, 9);

    assert_eq!((second.account_id, second.order_id), (26, 9));
    assert_eq!(second.side, BookSide::Sell);
    assert_eq!(second.expiry_block, Some(5_000));
    assert_eq!(second.next_order_id, 0);

    // A zeroed slot has no lot, which is how the walk tells it from an order.
    assert!(padding.is_none());
}

#[test]
fn an_order_type_that_names_no_side_is_refused() {
    // `Cancel` never rests. Seeing one means the decode slipped, and seeding
    // a book from a slipped decode is how a market ends up crossed.
    let data = level_return(&[order_words(25, 4, 100, 0, 7, 0)], 1);
    let error = walked_order(&data, 3, &BigUint::from(21_000u64)).unwrap_err();
    assert!(error.to_string().contains("names no side"), "{error}");
}

#[test]
fn a_call_encodes_its_selector_and_arguments() {
    let data = encoded_call(
        "getOrdersAtPriceLevel(uint256,uint256,uint256,uint256)",
        &[10, 21_000, 0, 200],
    );
    assert_eq!(data.len(), 2 + 8 + 4 * 64);
    assert!(data.starts_with("0x"));
    assert!(data.ends_with(&format!("{:064x}", 200)));
    assert!(data[10..].starts_with(&format!("{:064x}", 10)));
}

#[test]
fn the_seed_position_survives_the_archives_long() {
    // The snapshot writes a log index as an Avro `long`; a position that does
    // not read back makes recovery claim block zero.
    assert!(i64::try_from(SEED_LOG_INDEX).is_ok());
}

/// Live check against Monad mainnet. The walk asserts internally that it
/// reproduces `getOrderIdIndex`'s order count, so a successful walk is the
/// validation. The RPC only keeps state for the last few days, so this runs
/// near the head. Run with:
///   PERPL_RPC_HTTP_URL=... cargo test -p algo-mm-market-data \
///     perpl::seed -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn walking_the_chain_reproduces_the_books_order_count() {
    let url =
        std::env::var("PERPL_RPC_HTTP_URL").unwrap_or_else(|_| "https://rpc.monad.xyz".to_owned());
    let rpc = EvmRpcClient::new(url, None, 30).expect("rpc client");
    let instance = parse_address(DEFAULT_INSTANCE_ADDRESS).expect("instance address");
    // Past the finality lag, and well inside the node's state window.
    let target = rpc.block_number().await.expect("block number") - 20;

    let config = mon();
    let market = walk_market(&rpc, &instance, target, &config)
        .await
        .expect("walk (also checks the order-id index count)");
    assert!(!market.orders.is_empty(), "MON should hold resting orders");

    let snapshot = market.book_snapshot(&config, 0).expect("snapshot");
    let best_bid = snapshot.bids.first().map(|level| level.price);
    let best_ask = snapshot.asks.first().map(|level| level.price);
    eprintln!(
        "walked block {target}: {} orders, {} bid levels, {} ask levels, bbo {best_bid:?}/{best_ask:?}",
        market.orders.len(),
        snapshot.bids.len(),
        snapshot.asks.len(),
    );
    // Expired orders still rest in the walk, so the raw book can read as
    // crossed; `walk_state` is what prunes them.
    let state = walk_state(&rpc, &instance, target, &[config.clone()])
        .await
        .expect("walk state");
    let pruned = state.markets[0]
        .book_snapshot(&config, 0)
        .expect("snapshot");
    if let (Some(bid), Some(ask)) = (pruned.bids.first(), pruned.asks.first()) {
        assert!(
            bid.price < ask.price,
            "pruned book is crossed: {} >= {}",
            bid.price,
            ask.price
        );
    }
}

/// The premise of a parallel backfill: a run that seeds itself by walking the
/// chain holds the same book a run that recorded its way there would. Walk at
/// one block, apply every block after it, and the result must be the walk at
/// the later block.
///
/// Live against Monad mainnet, like the walk test above. Run with:
///   PERPL_RPC_HTTP_URL=... cargo test -p algo-mm-market-data \
///     perpl::seed::tests::a_walked_book_plus_its_logs -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn a_walked_book_plus_its_logs_is_the_later_walk() {
    /// Short enough to stay inside the node's state window, and inside the
    /// 100-block span a public `eth_getLogs` accepts.
    const BLOCKS: u64 = 90;

    let url =
        std::env::var("PERPL_RPC_HTTP_URL").unwrap_or_else(|_| "https://rpc.monad.xyz".to_owned());
    let rpc = EvmRpcClient::new(url, None, 30).expect("rpc client");
    let instance = parse_address(DEFAULT_INSTANCE_ADDRESS).expect("instance address");
    let configs = vec![mon()];

    // `PERPL_SEED_TEST_BLOCK` points the check at historical state, which is
    // what a backfill of old data actually walks; the default stays near the
    // head so the test runs against any node.
    let to = match std::env::var("PERPL_SEED_TEST_BLOCK") {
        Ok(block) => block.parse().expect("PERPL_SEED_TEST_BLOCK"),
        Err(_) => rpc.block_number().await.expect("block number") - 20,
    };
    let from = to - BLOCKS;
    let hash_at = |number: u64| {
        let rpc = rpc.clone();
        async move {
            let block: JsonValue = rpc
                .rpc(
                    "eth_getBlockByNumber",
                    serde_json::json!([to_hex_quantity(number), false]),
                )
                .await
                .expect("block");
            (
                block["hash"].as_str().expect("hash").to_owned(),
                hex_seconds_to_ns(block["timestamp"].as_str().expect("timestamp"))
                    .expect("timestamp"),
            )
        }
    };

    let mut state = walk_state(&rpc, &instance, from, &configs)
        .await
        .expect("seed walk");

    let mut venue = PerplVenue::new(
        instance,
        configs.clone(),
        None,
        None,
        std::time::Duration::from_secs(60),
    );
    let logs = rpc
        .logs(&address_hex(&instance), &ORDER_EVENT_TOPIC0S, from + 1, to)
        .await
        .expect("logs");
    eprintln!("replaying blocks {}..={to} ({} logs)", from + 1, logs.len());
    for number in (from + 1)..=to {
        let (hash, timestamp_ns) = hash_at(number).await;
        let block = BlockRef {
            number,
            hash,
            timestamp_ns,
        };
        let in_block: Vec<RpcLog> = logs
            .iter()
            .filter(|log| parse_hex_u64(&log.block_number).unwrap_or_default() == number)
            .cloned()
            .collect();
        venue
            .apply_block(
                &mut state,
                &block,
                &in_block,
                &crate::onchain::HeldMarkets::default(),
            )
            .expect("apply block");
    }

    let expected = walk_state(&rpc, &instance, to, &configs)
        .await
        .expect("target walk");

    // Queue sequences differ by construction: the walk hands them out in
    // price order, the event stream in arrival order. What has to agree is
    // which orders rest, and at what size and price.
    let resting = |state: &PerplState| {
        let mut orders: Vec<_> = state.markets[0]
            .orders
            .iter()
            .map(|(key, order)| {
                (
                    key.account_id,
                    key.order_id,
                    format!("{:?}", order.side),
                    order.price_raw.clone(),
                    order.lot_raw.clone(),
                )
            })
            .collect();
        orders.sort();
        orders
    };
    let replayed = resting(&state);
    let walked = resting(&expected);
    eprintln!(
        "replayed {} resting orders, walked {} at block {to}",
        replayed.len(),
        walked.len()
    );
    assert_eq!(replayed, walked);
}

#[test]
fn an_order_whose_price_disagrees_with_its_level_is_refused() {
    // A decode that slipped a word still yields plausible numbers, so the
    // level's price is checked against the one the order carries.
    let mut order = order_words(25, 0, 100, 0, 7, 0);
    order[2] = 20_000;
    let data = level_return(&[order], 1);
    let error = walked_order(&data, 3, &BigUint::from(21_000u64)).unwrap_err();
    assert!(error.to_string().contains("reports price 20000"), "{error}");
}

#[test]
fn the_chain_walk_is_on_unless_a_run_turns_it_off() {
    let cases = [
        (None, Some(true)),
        (Some("true"), Some(true)),
        (Some("1"), Some(true)),
        (Some("false"), Some(false)),
        (Some("NO"), Some(false)),
        (Some("maybe"), None),
    ];
    for (value, expected) in cases {
        // SAFETY: the suite is single-threaded over this variable.
        unsafe {
            match value {
                Some(value) => env::set_var(WALK_ENV, value),
                None => env::remove_var(WALK_ENV),
            }
        }
        assert_eq!(walk_enabled().ok(), expected, "{value:?}");
    }
    unsafe { env::remove_var(WALK_ENV) };
}

/// Everything names its block by number, which only holds up while the block
/// is final. A walk past the finalized head has to refuse rather than seed a
/// book that can still be replaced.
///
/// Live against Monad mainnet. Run with:
///   PERPL_RPC_HTTP_URL=<archive rpc> cargo test -p algo-mm-market-data \
///     perpl::seed::tests::an_unfinalized -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn an_unfinalized_block_is_refused() {
    let url =
        std::env::var("PERPL_RPC_HTTP_URL").unwrap_or_else(|_| "https://rpc.monad.xyz".to_owned());
    let rpc = EvmRpcClient::new(url, None, 30).expect("rpc client");
    let instance = parse_address(DEFAULT_INSTANCE_ADDRESS).expect("instance address");

    let (finalized, _) = rpc.finalized_head().await.expect("finalized head");
    let error = match walk_state(&rpc, &instance, finalized + 1_000, &[mon()]).await {
        Err(error) => error,
        Ok(_) => panic!("a block past the finalized head must not seed a book"),
    };
    assert!(
        error.to_string().contains("has only finalized"),
        "{error:#}"
    );
    // The finalized head itself is fine, which is what every seed uses.
    walk_state(&rpc, &instance, finalized, &[mon()])
        .await
        .expect("the finalized head seeds");
}

/// A market listed later than the seed block does not exist there, and the
/// contract says so by reverting. The walk has to read that as the empty book
/// it was, not fail and hand the run an empty book for *every* market.
///
/// This is what a regeneration hits: markets 100 and 110 were listed in
/// October 2026, so any chunk seeding before that covers them.
///
/// Live against Monad mainnet. Run with:
///   PERPL_RPC_HTTP_URL=<archive rpc> cargo test -p algo-mm-market-data \
///     perpl::seed::tests::a_market_listed_later -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn a_market_listed_later_seeds_empty_without_failing_the_walk() {
    // 2026-09-23. Markets 100 and 110 are not listed yet; the other ten are.
    const BLOCK: u64 = 107_446_718;
    let url =
        std::env::var("PERPL_RPC_HTTP_URL").unwrap_or_else(|_| "https://rpc.monad.xyz".to_owned());
    let rpc = EvmRpcClient::new(url, None, 30).expect("rpc client");
    let instance = parse_address(DEFAULT_INSTANCE_ADDRESS).expect("instance address");
    let configs = parse_markets(
        PerplMarketDataConfigFile::load(&canonical_market_data_config_path(
            "perpl-market-data.json",
        ))
        .expect("config"),
    )
    .expect("markets");
    assert!(
        configs.len() >= 12,
        "the canonical config lists every market"
    );

    let state = walk_state(&rpc, &instance, BLOCK, &configs)
        .await
        .expect("an unlisted market must not fail the walk");

    let resting: usize = state.markets.iter().map(|m| m.orders.len()).sum();
    assert!(resting > 0, "the listed markets should hold resting orders");
    for id in [100, 110] {
        let market = state
            .markets
            .iter()
            .find(|m| m.market_id == id)
            .expect("configured market");
        assert!(market.orders.is_empty(), "market {id} was not listed yet");
    }
    let listed = state
        .markets
        .iter()
        .filter(|m| !m.orders.is_empty())
        .count();
    eprintln!("block {BLOCK}: {resting} resting orders across {listed} listed markets");
    assert!(listed >= 5, "most markets were listed by then");
}
