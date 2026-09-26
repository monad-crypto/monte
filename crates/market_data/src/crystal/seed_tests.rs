use super::*;
use crate::evm_rpc::{EvmRpcClient, to_hex_quantity};
use serde_json::Value;

fn test_market() -> CrystalMarket {
    CrystalMarket {
        symbol: "MONUSDC".to_owned(),
        address: "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc".to_owned(),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: "1000000000000000000000".to_owned(),
        distance: 100,
        max_levels: 100,
    }
}

fn test_config() -> CrystalConfig {
    CrystalConfig {
        router_address: "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD".to_owned(),
        markets: vec![test_market()],
    }
}

/// Live check against Monad mainnet. `seed_orders` asserts internally that the
/// walked per-order sizes sum to each aggregate level, so a successful walk is
/// the validation. Run with:
///   CRYSTAL_RPC_HTTP_URL=... cargo test -p algo-mm-market-data \
///     crystal::seed -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn seed_walk_reconstructs_book_from_chain() {
    let url = std::env::var("CRYSTAL_RPC_HTTP_URL")
        .unwrap_or_else(|_| "https://rpc-mainnet.monadinfra.com".to_owned());
    let rpc = EvmRpcClient::new(url, None, 20).expect("rpc client");
    let latest = rpc.block_number().await.expect("block number");
    let target = latest - 20; // past finality lag, within the node's state window
    let block: Value = rpc
        .rpc(
            "eth_getBlockByNumber",
            serde_json::json!([to_hex_quantity(target), false]),
        )
        .await
        .expect("block");
    let hash = block["hash"].as_str().expect("block hash").to_owned();

    let config = test_config();
    let market = test_market();
    let orders = seed_orders(&rpc, &config, &market, &hash)
        .await
        .expect("seed walk (also validates per-level sums)");
    assert!(!orders.is_empty(), "expected some resting orders on chain");

    let snapshot = seed_snapshot(&market, 0, &orders);
    assert!(
        !snapshot.bids.is_empty() || !snapshot.asks.is_empty(),
        "seed snapshot should contain levels"
    );
    eprintln!(
        "seed @ block {target}: {} orders, {} bid levels, {} ask levels",
        orders.len(),
        snapshot.bids.len(),
        snapshot.asks.len()
    );
}
