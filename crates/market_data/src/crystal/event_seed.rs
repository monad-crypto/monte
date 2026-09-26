//! Full-depth, block-hash-pinned initialization. Never seed from a truncated BBO.
use super::decode::{bytes as abi_bytes, topic};
use super::event_book::{EventBook, Rules, integer};
use super::{BlockRecord, CrystalConfig, CrystalMarket, snapshot_call};
use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, ensure};
use serde_json::json;
use std::collections::BTreeMap;

pub(super) async fn snapshot(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
) -> Result<String> {
    rpc.rpc(
        "eth_call",
        json!([{"to": config.router_address, "data": snapshot_call(market)?},
        {"blockHash": hash, "requireCanonical": true}]),
    )
    .await
}

/// Compare each market's reconstructed closing book against the contract at the
/// batch's final block, before any of it is published.
pub(super) async fn verify_batch(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    records: &[Vec<BlockRecord>],
    stop: u64,
) -> Result<()> {
    for (index, market) in config.markets.iter().enumerate() {
        let last = records[index].last().context("empty Crystal batch")?;
        let expected = snapshot(rpc, config, market, &last.block_hash).await?;
        ensure!(
            last.snapshot == expected,
            "Crystal {} reconstructed book differs from RPC at block {stop}; batch not published",
            market.symbol
        );
    }
    Ok(())
}

/// Fetch the market's tick/price rules at a pinned block.
pub(super) async fn market_rules(
    rpc: &EvmRpcClient,
    market: &CrystalMarket,
    hash: &str,
) -> Result<Rules> {
    let mut params = Vec::new();
    for signature in ["marketType()", "tickSize()", "maxPrice()"] {
        let raw: String = rpc
            .rpc(
                "eth_call",
                json!([{"to": market.address, "data": &topic(signature)[..10]},
            {"blockHash": hash, "requireCanonical": true}]),
            )
            .await?;
        let data = abi_bytes(&raw)?;
        ensure!(data.len() == 32, "invalid Crystal market parameter");
        params.push(integer(&data)?);
    }
    let rules = Rules {
        market_type: params[0],
        tick_size: params[1],
        max_price: params[2],
    };
    ensure!(
        rules.market_type <= 1 && rules.max_price > 0 && rules.tick_size > 0,
        "invalid Crystal market rules"
    );
    Ok(rules)
}

/// Best bid and ask (raw) from the bounded snapshot at a pinned block.
pub(super) async fn best_bid_ask(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
) -> Result<(u128, u128)> {
    let expected = snapshot(rpc, config, market, hash).await?;
    let top = abi_bytes(&expected)?;
    ensure!(top.len() >= 64, "invalid Crystal seed snapshot");
    Ok((integer(&top[..32])?, integer(&top[32..64])?))
}

pub(super) async fn seed(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
) -> Result<EventBook> {
    let rules = market_rules(rpc, market, hash).await?;
    let expected = snapshot(rpc, config, market, hash).await?;
    let top = abi_bytes(&expected)?;
    ensure!(top.len() >= 64, "invalid Crystal seed snapshot");
    let best_bid = integer(&top[..32])?;
    let best_ask = integer(&top[32..64])?;
    let bids = levels(rpc, config, market, hash, &rules, false, best_bid).await?;
    let asks = levels(rpc, config, market, hash, &rules, true, best_ask).await?;
    let book = EventBook { rules, bids, asks };
    ensure!(
        book.snapshot(market)? == expected,
        "full Crystal seed differs from bounded snapshot"
    );
    Ok(book)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn levels(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    market: &CrystalMarket,
    hash: &str,
    rules: &Rules,
    ascending: bool,
    start: u128,
) -> Result<BTreeMap<u128, u128>> {
    if start == 0 || start == rules.max_price {
        return Ok(BTreeMap::new());
    }
    let tick = rules.tick(start)?;
    let distance = if ascending {
        rules
            .tick(rules.max_price)?
            .checked_sub(tick)
            .context("invalid ask tick")?
    } else {
        tick
    };
    let data = format!(
        "{}{:0>64}{:064x}{start:064x}{distance:064x}{:064x}{:064x}",
        &topic("getPriceLevels(address,bool,uint256,uint256,uint256,uint256)")[..10],
        &market.address[2..],
        u8::from(ascending),
        1,
        0
    );
    let raw: String = rpc
        .rpc(
            "eth_call",
            json!([{"to": config.router_address, "data": data},
        {"blockHash": hash, "requireCanonical": true}]),
        )
        .await?;
    let data = abi_bytes(&raw)?;
    ensure!(
        data.len() >= 64 && integer(&data[..32])? == 32,
        "invalid full seed offset"
    );
    let len = usize::try_from(integer(&data[32..64])?)?;
    ensure!(
        len == data.len() - 64 && len % 32 == 0,
        "invalid full seed length"
    );
    let mut result = BTreeMap::new();
    let mut previous = None;
    for bucket in data[64..].chunks_exact(32) {
        let price = integer(&bucket[..16])?;
        let size = integer(&bucket[16..])?;
        ensure!(
            price > 0 && price < rules.max_price && size > 0 && size < (1_u128 << 112),
            "invalid full seed level"
        );
        rules.tick(price)?;
        ensure!(
            previous.is_none_or(|prev| if ascending {
                price > prev
            } else {
                price < prev
            }),
            "unsorted full seed levels"
        );
        previous = Some(price);
        result.insert(price, size);
    }
    ensure!(result.contains_key(&start), "full seed missing best level");
    Ok(result)
}
