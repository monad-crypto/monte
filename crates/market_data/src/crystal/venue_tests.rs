use super::*;
use crate::crystal::store::{StoredSnapshot, write_test_file};

fn market(byte: &str) -> CrystalMarket {
    CrystalMarket {
        symbol: format!("M{byte}USDC"),
        address: format!("0x{}", byte.repeat(20)),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: "1000000000000000000000".into(),
        distance: 100,
        max_levels: 100,
    }
}

/// A writer stopped partway through publishing a window left market `b` a
/// window behind `a`. A resume walks the chain at one block for both, so it
/// must be the newest block `b` reached: resuming after `a`'s would never
/// write that window for `b`.
#[test]
fn a_resume_walks_at_the_newest_snapshot_every_market_reached() {
    const WINDOW_NS: i64 = 900 * 1_000_000_000;
    let window = |index: i64| {
        let start = 1_699_999_200_000_000_000 + index * WINDOW_NS;
        (start, start + WINDOW_NS)
    };
    let root = std::env::temp_dir().join(format!("crystal-frontier-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let (a, b) = (market("11"), market("22"));
    let write = |market: &CrystalMarket, index: i64, block: i64| {
        let snapshot = StoredSnapshot {
            snapshot_timestamp_ns: window(index).0,
            block_number: block,
            block_hash: format!("0x{block:x}"),
            orders: Vec::new(),
        };
        write_test_file(
            &root,
            "snapshot",
            &market.address.to_ascii_lowercase(),
            &[snapshot],
            window(index),
        );
    };
    write(&a, 0, 10);
    write(&a, 1, 20);
    write(&b, 0, 10);

    let config = CrystalConfig {
        router_address: format!("0x{}", "33".repeat(20)),
        markets: vec![a, b],
    };
    let rpc = EvmRpcClient::new("http://127.0.0.1:1".to_owned(), None, 1).unwrap();
    let venue = CrystalVenue::new(config, rpc);
    assert_eq!(
        venue.archived_frontier(&root).unwrap(),
        Some((10, "0xa".to_owned()))
    );
    let _ = std::fs::remove_dir_all(&root);
}
