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
