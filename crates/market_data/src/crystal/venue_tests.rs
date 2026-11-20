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
/// window behind `a`. Each market resumes from its own newest snapshot: `b`
/// is walked at the block it reached, and `a` at its own later one, which the
/// engine holds it back through.
#[test]
fn each_market_resumes_at_its_own_newest_snapshot() {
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
        venue.archived_frontiers(&root).unwrap(),
        vec![Some((20, "0x14".to_owned())), Some((10, "0xa".to_owned()))]
    );
    let _ = std::fs::remove_dir_all(&root);
}
