use super::*;

fn market(symbol: &str, byte: u8) -> MarketConfig {
    MarketConfig {
        symbol: symbol.to_string(),
        address: [byte; 20],
    }
}

fn params() -> MarketParams {
    MarketParams {
        price_precision: 100_000_000,
        size_precision: BigUint::from(1_000_000_000u64),
    }
}

/// A venue with no config watcher, so nothing here needs an RPC endpoint.
fn venue(markets: Vec<MarketConfig>, write: (Option<i64>, Option<i64>)) -> KuruVenue {
    let params = markets.iter().map(|_| params()).collect();
    KuruVenue::new(markets, params, write.0, write.1, None)
}

fn resting(order_id: u64, price_raw: u64) -> ActiveOrder {
    ActiveOrder {
        order_id,
        owner: [0; 20],
        side: Side::Buy,
        price_raw,
        size_raw: BigUint::from(5u64),
        last_block_number: 1,
        last_transaction_hash: [0; 32],
        last_log_index: 0,
        last_timestamp_ns: 1,
    }
}

fn state_with(books: &[(&MarketConfig, u64)]) -> KuruState {
    KuruState {
        markets: books
            .iter()
            .map(|(market, order_id)| KuruMarketState {
                address_hex: address_hex(&market.address),
                orders: HashMap::from([(*order_id, resting(*order_id, 100))]),
                ..Default::default()
            })
            .collect(),
    }
}

fn at() -> BlockRef {
    BlockRef {
        number: 10,
        hash: "0xblock".into(),
        timestamp_ns: 1_700_000_000_000_000_000,
    }
}

fn order_ids(state: &KuruState, index: usize) -> Vec<u64> {
    let mut ids: Vec<u64> = state.markets[index].orders.keys().copied().collect();
    ids.sort();
    ids
}

#[test]
fn write_bounds_decide_which_snapshots_are_persisted() {
    let a = market("MON/USDC", 0x11);
    let (start, end) = (2_000, 3_000);
    let venue = venue(vec![a.clone()], (Some(start), Some(end)));
    let state = state_with(&[(&a, 7)]);

    assert!(
        venue
            .snapshot(&state, 0, &at(), start - 1)
            .unwrap()
            .is_none(),
        "before WRITE_START_NS"
    );
    assert!(
        venue.snapshot(&state, 0, &at(), start).unwrap().is_some(),
        "WRITE_START_NS is inclusive"
    );
    assert!(
        venue.snapshot(&state, 0, &at(), end).unwrap().is_none(),
        "WRITE_END_NS is exclusive"
    );
}

/// Every market is fetched in one `eth_getLogs`, so a pass costs one request
/// however many markets there are.
#[test]
fn every_market_is_fetched_in_one_log_filter() {
    let filters = venue(vec![market("A", 1), market("B", 2)], (None, None)).log_filters();
    assert_eq!(filters.len(), 1);
    assert_eq!(
        filters[0]["address"],
        serde_json::json!([address_hex(&[1; 20]), address_hex(&[2; 20])])
    );
    assert_eq!(
        filters[0]["topics"],
        serde_json::json!([KURU_MARKET_EVENT_TOPIC0S])
    );
}

/// An empty address list matches every contract on the chain, so a venue
/// with no markets must fetch nothing rather than everything.
#[test]
fn no_markets_means_no_log_filter() {
    assert!(venue(Vec::new(), (None, None)).log_filters().is_empty());
}

/// A writer stopped partway through publishing a window left market `b` a
/// window behind `a`. Each market is read at its own newest snapshot;
/// recording resumes after `b`'s block, and `a` is reported ahead so the
/// engine holds it back through its own.
#[test]
fn recovery_reads_each_market_at_its_own_newest_snapshot() {
    use crate::onchain::SeedBlock;
    use crate::onchain::files::write_test_window;
    const WINDOW_NS: i64 = 900 * 1_000_000_000;
    let window = |index: i64| {
        let start = 1_699_999_200_000_000_000 + index * WINDOW_NS;
        (start, start + WINDOW_NS)
    };
    let root = std::env::temp_dir().join(format!("kuru-recover-per-market-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (a, b) = (market("A/USDC", 0x11), market("B/USDC", 0x22));
    let write = |market: &MarketConfig, index: i64, block: u64, order_id: u64| {
        let state = state_with(&[(market, order_id)]);
        let (start, end) = window(index);
        let row =
            build_snapshot_avro(start, block, &state.markets[0].orders, None, &params()).unwrap();
        write_test_window(
            root.join(KURU_DATA_DIR_NAME)
                .join("snapshot")
                .join(address_hex(&market.address)),
            snapshot_schema(),
            (start, end),
            &[row],
        );
    };
    write(&a, 0, 10, 11);
    write(&a, 1, 20, 12);
    write(&b, 0, 10, 21);

    let addresses = [address_hex(&a.address), address_hex(&b.address)];
    let seed = recover(&root, &addresses, i64::MAX).unwrap().unwrap();
    assert_eq!(seed.at, SeedBlock::At(10));
    assert_eq!(seed.ahead, [(0, 20)]);
    assert_eq!(order_ids(&seed.state, 0), [12], "a at its own newest");
    assert_eq!(order_ids(&seed.state, 1), [21]);
    let _ = std::fs::remove_dir_all(&root);
}
