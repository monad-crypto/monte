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

#[tokio::test]
async fn reconcile_matches_checkpointed_books_to_the_config_by_address() {
    let (a, b) = (market("MON/USDC", 0x11), market("WETH/USDC", 0x22));
    // The config now lists them the other way round.
    let venue = venue(vec![b.clone(), a.clone()], (None, None));
    let mut state = state_with(&[(&a, 7), (&b, 8)]);

    venue.reconcile(&mut state, &at()).await.unwrap();

    assert_eq!(
        state.markets[0].address_hex,
        address_hex(&b.address),
        "books follow the config order"
    );
    assert_eq!(order_ids(&state, 0), [8], "each book followed its market");
    assert_eq!(order_ids(&state, 1), [7]);
}

#[tokio::test]
async fn reconcile_starts_an_unknown_market_empty_and_drops_one_that_left() {
    let (a, b) = (market("MON/USDC", 0x11), market("WETH/USDC", 0x22));
    let shrunk = venue(vec![a.clone()], (None, None));
    let mut state = state_with(&[(&a, 7), (&b, 8)]);

    shrunk.reconcile(&mut state, &at()).await.unwrap();
    assert_eq!(state.markets.len(), 1);
    assert_eq!(order_ids(&state, 0), [7]);

    // A market the checkpoint has never seen starts from an empty book, as a
    // fresh run does; Kuru has no on-chain book to walk.
    let grown = venue(vec![a.clone(), b.clone()], (None, None));
    grown.reconcile(&mut state, &at()).await.unwrap();
    assert_eq!(state.markets.len(), 2);
    assert!(state.markets[1].orders.is_empty());
}

#[tokio::test]
async fn reconcile_rebuilds_the_live_book_from_the_checkpointed_orders() {
    let a = market("MON/USDC", 0x11);
    let venue = venue(vec![a.clone()], (None, None));
    let mut state = state_with(&[(&a, 7)]);
    // The normalizer is derived, so a freshly decoded checkpoint has none.
    assert!(
        venue
            .live_snapshot(&state, 0, 1)
            .is_some_and(|update| format!("{update:?}").contains("bids: []")),
        "an un-rehydrated book looks empty"
    );

    venue.reconcile(&mut state, &at()).await.unwrap();

    let update = venue.live_snapshot(&state, 0, 1).expect("a live snapshot");
    assert!(
        !format!("{update:?}").contains("bids: []"),
        "the resting order is back on the live book: {update:?}"
    );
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
