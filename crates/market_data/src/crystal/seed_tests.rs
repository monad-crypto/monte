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

/// Full pipeline against live chain: record a small block range to a temp
/// archive, replay it through the normalizer into a Feed, and confirm the
/// reconstructed order-by-order book matches the contract's aggregate levels at
/// the final block. Run with --ignored.
#[tokio::test]
#[ignore]
async fn recording_then_replay_matches_chain() {
    use crate::crystal::{decode_snapshot, replay, snapshot_call};
    use algo_mm_core::InstrumentId;
    use algo_mm_feed::Feed;

    let url = std::env::var("CRYSTAL_RPC_HTTP_URL")
        .unwrap_or_else(|_| "https://rpc-mainnet.monadinfra.com".to_owned());
    let rpc = EvmRpcClient::new(url, None, 30).unwrap();
    let head = rpc.block_number().await.unwrap();
    let end = head - 25;
    let start = end - 2; // 3-block window keeps the RPC burst small

    async fn block(rpc: &EvmRpcClient, n: u64) -> (String, u64) {
        let b: Value = rpc
            .rpc(
                "eth_getBlockByNumber",
                serde_json::json!([to_hex_quantity(n), false]),
            )
            .await
            .unwrap();
        let hash = b["hash"].as_str().unwrap().to_owned();
        let ts = crate::evm_rpc::parse_hex_u64(b["timestamp"].as_str().unwrap()).unwrap();
        (hash, ts * 1_000_000_000)
    }

    let config = test_config();
    let market = test_market();
    let root = std::env::temp_dir().join(format!("crystal-live-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let config_path = root.join("crystal.json");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    let source = crate::onchain::source::RpcLogSource::new(rpc.clone());
    let settings = crate::onchain::engine::EngineSettings {
        root: &root,
        segment_ns: 900_000_000_000,
        snapshot_ns: 60_000_000_000,
        batch: 5,
        codec: apache_avro::Codec::Null,
        spool: None,
        follow: false,
    };
    let venue = super::super::venue::CrystalVenue::new(config.clone(), rpc.clone());
    let mut engine = crate::onchain::engine::Engine::open(venue, &source, &settings, start)
        .await
        .unwrap();
    engine
        .record_to(&source, &settings, &mut NoLive, end)
        .await
        .unwrap();
    engine.finish(&source, &settings).await.unwrap();

    let (_, start_ts) = block(&rpc, start).await;
    let (end_hash, end_ts) = block(&rpc, end).await;

    let source = replay::CrystalHistoricalSource::new(Some(config_path)).unwrap();
    let instrument = InstrumentId::from("CRYSTAL.MONUSDC");
    let packets = source
        .load_packets(&root, &instrument, start_ts, end_ts + 1, false, None)
        .unwrap();

    let mut feed = Feed::new("CRYSTAL.MONUSDC");
    for packet in &packets {
        for update in packet.updates() {
            if let Some(snapshot) = update.as_book_snapshot() {
                feed = Feed::from_levels(
                    "CRYSTAL.MONUSDC",
                    snapshot.bids.clone(),
                    snapshot.asks.clone(),
                );
            } else if let Some(obu) = update.as_order_book_update() {
                feed.apply_order_book_update(obu);
            }
        }
    }

    // Expected aggregate book from the contract at the final block.
    let raw: String = rpc
        .rpc(
            "eth_call",
            serde_json::json!([
                {"to": config.router_address, "data": snapshot_call(&market).unwrap()},
                {"blockHash": end_hash, "requireCanonical": true},
            ]),
        )
        .await
        .unwrap();
    let expected = decode_snapshot(&market, end_ts, &raw).unwrap();

    let check =
        |label: &str, levels: &[algo_mm_feed::FeedBookLevel], side_qty: &dyn Fn(f64) -> f64| {
            for level in levels {
                let got = side_qty(level.price);
                let want = level.quantity();
                let tol = (want.abs() * 1e-6).max(1e-6);
                assert!(
                    (got - want).abs() <= tol,
                    "{label} @ {}: replay {got} vs chain {want}",
                    level.price
                );
            }
        };
    check("bid", &expected.bids, &|p| feed.buy_book().quantity_at(p));
    check("ask", &expected.asks, &|p| feed.sell_book().quantity_at(p));
    eprintln!(
        "recorded+replayed blocks {start}..={end}: {} packets, {} bid / {} ask levels matched chain",
        packets.len(),
        expected.bids.len(),
        expected.asks.len()
    );
    let _ = std::fs::remove_dir_all(&root);
}

struct NoLive;

impl crate::onchain::live::LiveSink for NoLive {
    fn publish(
        &mut self,
        _: &str,
        _: &str,
        _: &crate::onchain::MarketKey,
        _: i64,
        _: i64,
        _: Vec<algo_mm_engine::MarketDataUpdate>,
    ) {
    }
}
