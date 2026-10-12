use super::*;
use crate::crystal::CrystalConfig;

fn market(symbol: &str, byte: &str) -> CrystalMarket {
    CrystalMarket {
        symbol: symbol.into(),
        address: format!("0x{}", byte.repeat(20)),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: "1000000000000000000000".into(),
        distance: 100,
        max_levels: 100,
    }
}

/// A venue whose RPC endpoint cannot be reached, so any walk fails the test
/// rather than silently costing a round trip.
fn venue(markets: Vec<CrystalMarket>) -> CrystalVenue {
    let config = CrystalConfig {
        router_address: format!("0x{}", "22".repeat(20)),
        markets,
    };
    config.validate().unwrap();
    let rpc = EvmRpcClient::new("http://127.0.0.1:1/unreachable".into(), None, 1).unwrap();
    CrystalVenue::new(config, rpc)
}

fn order(price_raw: u128, order_id: u128) -> SeedOrder {
    SeedOrder {
        side: Side::Buy,
        price_raw,
        order_id,
        size_raw: 1_000_000,
    }
}

fn book(market: &CrystalMarket, order_id: u128) -> CrystalBookState {
    CrystalBookState::from_orders(market.clone(), &[order(26_819_000, order_id)])
}

fn at() -> BlockRef {
    BlockRef {
        number: 1_000,
        hash: "0xblock".into(),
        timestamp_ns: 1_700_000_000_000_000_000,
    }
}

fn symbols(state: &CrystalState) -> Vec<String> {
    state
        .books
        .iter()
        .map(|book| book.market().symbol.clone())
        .collect()
}

fn ids(state: &CrystalState, index: usize) -> Vec<u128> {
    state.books[index]
        .orders()
        .iter()
        .map(|order| order.order_id)
        .collect()
}

#[tokio::test]
async fn reconcile_keeps_an_unchanged_market_list_without_walking() {
    let (a, b) = (market("MONUSDC", "11"), market("AAAUSDC", "33"));
    let venue = venue(vec![a.clone(), b.clone()]);
    let mut state = CrystalState {
        books: vec![book(&a, 7), book(&b, 8)],
    };
    // The RPC is unreachable, so this only succeeds if no walk is attempted.
    venue.reconcile(&mut state, &at()).await.unwrap();
    assert_eq!(symbols(&state), ["MONUSDC", "AAAUSDC"]);
    assert_eq!(ids(&state, 0), [7]);
    assert_eq!(ids(&state, 1), [8]);
}

#[tokio::test]
async fn reconcile_reorders_books_to_match_the_config_without_walking() {
    let (a, b) = (market("MONUSDC", "11"), market("AAAUSDC", "33"));
    let venue = venue(vec![b.clone(), a.clone()]);
    // The checkpoint was written when the config listed MONUSDC first.
    let mut state = CrystalState {
        books: vec![book(&a, 7), book(&b, 8)],
    };
    venue.reconcile(&mut state, &at()).await.unwrap();
    assert_eq!(symbols(&state), ["AAAUSDC", "MONUSDC"]);
    assert_eq!(ids(&state, 0), [8], "each book followed its own market");
    assert_eq!(ids(&state, 1), [7]);
}

#[tokio::test]
async fn reconcile_drops_a_book_whose_market_left_the_config_without_walking() {
    let (a, b) = (market("MONUSDC", "11"), market("AAAUSDC", "33"));
    let venue = venue(vec![a.clone()]);
    let mut state = CrystalState {
        books: vec![book(&a, 7), book(&b, 8)],
    };
    venue.reconcile(&mut state, &at()).await.unwrap();
    assert_eq!(symbols(&state), ["MONUSDC"]);
    assert_eq!(ids(&state, 0), [7]);
}

#[tokio::test]
async fn reconcile_adopts_edited_market_settings_without_walking() {
    let original = market("MONUSDC", "11");
    let mut edited = original.clone();
    edited.max_levels = 250;
    edited.scale_factor = "1000000000000000000".into();
    let venue = venue(vec![edited.clone()]);
    let mut state = CrystalState {
        books: vec![book(&original, 7)],
    };
    venue.reconcile(&mut state, &at()).await.unwrap();
    assert_eq!(state.books[0].market().max_levels, 250);
    assert_eq!(
        state.books[0].market().scale_factor,
        "1000000000000000000",
        "the book prices its orders from its own copy of the market"
    );
    assert_eq!(ids(&state, 0), [7], "the resting orders are kept");
}

#[tokio::test]
async fn reconcile_walks_only_the_market_the_checkpoint_is_missing() {
    let (a, b) = (market("MONUSDC", "11"), market("AAAUSDC", "33"));
    let venue = venue(vec![a.clone(), b.clone()]);
    let mut state = CrystalState {
        books: vec![book(&a, 7)],
    };
    // Only AAAUSDC needs a walk, and the RPC is unreachable, so reconcile
    // fails there rather than returning a market list that would later be
    // indexed out of bounds.
    let error = format!(
        "{:#}",
        venue.reconcile(&mut state, &at()).await.unwrap_err()
    );
    assert!(error.contains("eth_call"), "{error}");
    assert!(
        !error.contains("MONUSDC"),
        "MONUSDC was not walked: {error}"
    );
}
