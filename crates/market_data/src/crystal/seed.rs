//! Per-order Crystal book seed via an on-chain FIFO linked-list walk.
//!
//! The event feed is order-by-order, so replay must start from per-order state.
//! `getPriceLevelsFromMid`/`getPriceLevels` only expose aggregate level sizes, so
//! this walks each occupied price level's FIFO queue (`PriceLevel.fillNext`, then
//! each order's `fillAfter`) via `getOrder`/`getOrderByCloid` to recover the
//! individual resting orders and their ids.
//!
//! Order ids follow the on-chain pointer encoding, which matches the id field in
//! `OrdersUpdated`/`Fill` events: native orders use the raw id, cloid orders use
//! `(cloid << 41) | userId` (pointers `>= 1 << 41`). Keying seed orders by the
//! pointer value therefore lets later events find them.
//!
//! Validated live against Monad mainnet: the per-order sizes sum exactly to each
//! aggregate level from `getPriceLevels`, which this module asserts per level.
use super::CrystalConfig;
use super::CrystalMarket;
use super::decode::{bytes as abi_bytes, topic};
use super::event_book::integer;
use super::event_seed;
use crate::evm_rpc::EvmRpcClient;
use algo_mm_core::Side;
use algo_mm_engine::BookSnapshot;
use algo_mm_feed::{BookOrder, FeedBookLevel};
use anyhow::{Context, Result, ensure};
use serde_json::json;

/// Pointers at or above this value are cloid-encoded as `(cloid << 41) | userId`.
const CLOID_BASE: u128 = 1 << 41;
const MASK_41: u128 = CLOID_BASE - 1;
/// Guard against a corrupt or cyclic FIFO chain.
const MAX_ORDERS_PER_LEVEL: usize = 100_000;

pub(super) struct SeedOrder {
    pub side: Side,
    pub price_raw: u128,
    pub order_id: u128,
    pub size_raw: u128,
}

fn selector(signature: &str) -> String {
    topic(signature)[..10].to_owned()
}

fn enc_address(address: &str) -> String {
    format!("{:0>64}", &address[2..])
}

fn enc_uint(value: u128) -> String {
    format!("{value:064x}")
}

async fn eth_call(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    hash: &str,
    data: String,
) -> Result<Vec<u8>> {
    // The FIFO walk issues many sequential eth_calls; public RPCs rate-limit the
    // burst. Seeding is a one-time startup cost, so retry 429s with backoff.
    let mut delay_ms = 200;
    let raw: String = loop {
        match rpc
            .rpc(
                "eth_call",
                json!([{"to": config.router_address, "data": data.clone()},
                {"blockHash": hash, "requireCanonical": true}]),
            )
            .await
        {
            Ok(raw) => break raw,
            Err(error) => {
                let message = error.to_string();
                if delay_ms <= 3_200 && (message.contains("429") || message.contains("Too Many"))
                {
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    delay_ms *= 2;
                    continue;
                }
                return Err(error);
            }
        }
    };
    abi_bytes(&raw)
}

fn word(data: &[u8], index: usize) -> Result<u128> {
    let start = index * 32;
    integer(data.get(start..start + 32).context("truncated ABI word")?)
}

/// FIFO head pointer for a price level (`PriceLevel.fillNext`).
async fn level_head(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
    price: u128,
) -> Result<u128> {
    let data = format!(
        "{}{}{}",
        selector("getPriceLevel(address,uint256)"),
        enc_address(&market.address),
        enc_uint(price)
    );
    let bytes = eth_call(rpc, config, hash, data).await?;
    ensure!(bytes.len() >= 128, "invalid Crystal getPriceLevel return");
    word(&bytes, 3)
}

/// Resting order `(size, fillAfter)` for a FIFO pointer, resolving native vs
/// cloid orders. The `Order` tuple is
/// `[isBuy, market, price, size, orderType, userId, fillBefore, fillAfter]`.
async fn order_size_and_next(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
    price: u128,
    pointer: u128,
) -> Result<(u128, u128)> {
    let data = if pointer > MASK_41 {
        format!(
            "{}{}{}",
            selector("getOrderByCloid(uint256,uint256)"),
            enc_uint(pointer & MASK_41),
            enc_uint(pointer >> 41)
        )
    } else {
        format!(
            "{}{}{}{}",
            selector("getOrder(address,uint256,uint256)"),
            enc_address(&market.address),
            enc_uint(price),
            enc_uint(pointer)
        )
    };
    let bytes = eth_call(rpc, config, hash, data).await?;
    ensure!(bytes.len() >= 256, "invalid Crystal getOrder return");
    Ok((word(&bytes, 3)?, word(&bytes, 7)?))
}

/// Walk every resting order in the book at `hash`, asserting the per-order sizes
/// reproduce each aggregate level.
pub(super) async fn seed_orders(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
) -> Result<Vec<SeedOrder>> {
    let rules = event_seed::market_rules(rpc, market, hash).await?;
    let (best_bid, best_ask) = event_seed::best_bid_ask(rpc, config, market, hash).await?;
    let bids = event_seed::levels(rpc, config, market, hash, &rules, false, best_bid).await?;
    let asks = event_seed::levels(rpc, config, market, hash, &rules, true, best_ask).await?;

    let mut orders = Vec::new();
    for (side, levels) in [(Side::Buy, bids), (Side::Sell, asks)] {
        for (price, aggregate) in levels {
            let mut sum = 0_u128;
            let mut pointer = level_head(rpc, config, market, hash, price).await?;
            let mut steps = 0;
            while pointer != 0 {
                ensure!(
                    steps < MAX_ORDERS_PER_LEVEL,
                    "Crystal FIFO walk exceeded {MAX_ORDERS_PER_LEVEL} orders at price {price}"
                );
                let (size, next) =
                    order_size_and_next(rpc, config, market, hash, price, pointer).await?;
                if size > 0 {
                    sum = sum.checked_add(size).context("Crystal seed size overflow")?;
                    orders.push(SeedOrder {
                        side,
                        price_raw: price,
                        order_id: pointer,
                        size_raw: size,
                    });
                }
                pointer = next;
                steps += 1;
            }
            ensure!(
                sum == aggregate,
                "Crystal seed walk sum {sum} != aggregate {aggregate} at price {price}"
            );
        }
    }
    Ok(orders)
}

/// Convert walked orders into a per-order [`BookSnapshot`] the normalizer can
/// seed from. Order ids are `"{price_raw}:{pointer}"`, matching the keys the
/// normalizer derives from events; quantities are in base units.
pub(super) fn seed_snapshot(
    market: &CrystalMarket,
    timestamp: u64,
    orders: &[SeedOrder],
) -> BookSnapshot {
    let base = |order: &SeedOrder, price: f64| match order.side {
        Side::Buy => order.size_raw as f64 / 10_f64.powi(market.quote_decimals as i32) / price,
        Side::Sell => order.size_raw as f64 / 10_f64.powi(market.base_decimals as i32),
    };
    let build = |side: Side| -> Vec<FeedBookLevel> {
        let mut levels: Vec<FeedBookLevel> = Vec::new();
        for order in orders.iter().filter(|order| order.side == side) {
            let price = market.price(order.price_raw);
            let book_order = BookOrder::new(
                format!("{}:{}", order.price_raw, order.order_id),
                base(order, price),
            );
            match levels.iter_mut().find(|level| level.price == price) {
                Some(level) => level.orders.push(book_order),
                None => levels.push(FeedBookLevel::new(price, vec![book_order])),
            }
        }
        match side {
            Side::Buy => levels.sort_by(|a, b| b.price.total_cmp(&a.price)),
            Side::Sell => levels.sort_by(|a, b| a.price.total_cmp(&b.price)),
        }
        levels
    };
    BookSnapshot::new(timestamp, market.instrument(), build(Side::Buy), build(Side::Sell))
}

#[cfg(test)]
#[path = "seed_tests.rs"]
mod tests;
