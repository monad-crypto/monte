use super::CrystalMarket;
use algo_mm_core::Side;
use algo_mm_engine::BookSnapshot;
use algo_mm_feed::{FeedBookLevel, TradeUpdate};
use anyhow::{Context, Result, ensure};
use sha3::{Digest, Keccak256};

pub(crate) fn topic(signature: &str) -> String {
    format!("0x{}", hex::encode(Keccak256::digest(signature.as_bytes())))
}

pub(crate) fn trade_topic() -> String {
    topic("Trade(address,address,bool,uint256,uint256,uint256,uint256)")
}

pub fn snapshot_call(market: &CrystalMarket) -> Result<String> {
    market.validate()?;
    let signature = topic("getPriceLevelsFromMid(address,uint256,uint256,uint256)");
    Ok(format!(
        "{}{:0>64}{:064x}{:064x}{:064x}",
        &signature[..10],
        &market.address[2..],
        market.distance,
        1,
        market.max_levels
    ))
}

pub(crate) fn bytes(raw: &str) -> Result<Vec<u8>> {
    hex::decode(raw.strip_prefix("0x").context("ABI data needs 0x prefix")?)
        .context("invalid ABI hex")
}

/// An address left-padded to an indexed log topic.
pub(crate) fn address_topic(address: &str) -> String {
    format!("0x{:0>64}", &address[2..])
}

fn word(data: &[u8], offset: usize) -> Result<&[u8]> {
    data.get(offset..offset.checked_add(32).context("ABI offset overflow")?)
        .context("truncated ABI word")
}

fn integer(data: &[u8]) -> Result<u128> {
    ensure!(
        data.len() == 32 && data[..16].iter().all(|b| *b == 0),
        "ABI integer exceeds u128"
    );
    Ok(u128::from_be_bytes(data[16..].try_into()?))
}

fn dynamic(data: &[u8], slot: usize) -> Result<&[u8]> {
    let offset = usize::try_from(integer(word(data, slot * 32)?)?)?;
    ensure!(
        offset >= 128 && offset % 32 == 0,
        "invalid snapshot ABI offset"
    );
    let len = usize::try_from(integer(word(data, offset)?)?)?;
    ensure!(len % 32 == 0, "snapshot bucket data is not word aligned");
    let start = offset.checked_add(32).context("ABI offset overflow")?;
    data.get(start..start.checked_add(len).context("ABI length overflow")?)
        .context("truncated snapshot buckets")
}

/// Decode exact price buckets (interval=1). Bid sizes are quote units;
/// normalize them to base units before constructing the engine book.
pub fn decode_snapshot(market: &CrystalMarket, timestamp: u64, raw: &str) -> Result<BookSnapshot> {
    market.validate()?;
    let data = bytes(raw)?;
    ensure!(
        data.len() >= 192 && data.len() % 32 == 0,
        "invalid Crystal snapshot ABI length"
    );
    let mut sides = Vec::new();
    for slot in [2, 3] {
        let mut levels = Vec::new();
        let mut previous = None;
        for bucket in dynamic(&data, slot)?.chunks_exact(32) {
            let raw_price = u128::from_be_bytes(bucket[..16].try_into()?);
            let raw_size = u128::from_be_bytes(bucket[16..].try_into()?);
            ensure!(raw_price > 0 && raw_size > 0, "zero Crystal price or size");
            if let Some(prev) = previous {
                ensure!(
                    if slot == 2 {
                        raw_price < prev
                    } else {
                        raw_price > prev
                    },
                    "Crystal book is not strictly sorted"
                );
            }
            previous = Some(raw_price);
            let price = market.price(raw_price);
            let quantity = if slot == 2 {
                raw_size as f64 / 10_f64.powi(market.quote_decimals as i32) / price
            } else {
                raw_size as f64 / 10_f64.powi(market.base_decimals as i32)
            };
            ensure!(
                price.is_finite() && quantity.is_finite() && quantity > 0.0,
                "invalid normalized Crystal level"
            );
            levels.push(FeedBookLevel::aggregate(price, quantity));
        }
        ensure!(
            levels.len() as u64 <= market.max_levels,
            "Crystal snapshot exceeds configured depth"
        );
        sides.push(levels);
    }
    let asks = sides.pop().expect("two sides");
    let bids = sides.pop().expect("two sides");
    let highest_bid = integer(word(&data, 0)?)?;
    let lowest_ask = integer(word(&data, 32)?)?;
    // Crystal uses unchecked subtraction for the bid tick-distance bound.
    ensure!(
        highest_bid == 0 || !bids.is_empty(),
        "Crystal returned a bid price without bid levels; reduce distance"
    );
    if let Some(bid) = bids.first() {
        ensure!(
            bid.price == market.price(highest_bid),
            "Crystal best bid differs from first bucket"
        );
    }
    if let Some(ask) = asks.first() {
        ensure!(
            ask.price == market.price(lowest_ask),
            "Crystal best ask differs from first bucket"
        );
    }
    if let (Some(bid), Some(ask)) = (bids.first(), asks.first()) {
        ensure!(bid.price < ask.price, "crossed Crystal CLOB snapshot");
    }
    Ok(BookSnapshot::new(
        timestamp,
        market.instrument(),
        bids,
        asks,
    ))
}

/// Aggregate taker transfer price, including fees and any AMM execution.
/// Never also emit Fill events as trades, which would count CLOB volume twice.
pub fn decode_trade(market: &CrystalMarket, timestamp: u64, raw: &str) -> Result<TradeUpdate> {
    market.validate()?;
    let data = bytes(raw)?;
    ensure!(data.len() == 160, "Crystal Trade needs five ABI words");
    let is_buy = integer(word(&data, 0)?)?;
    ensure!(is_buy <= 1, "invalid Crystal Trade boolean");
    let amount_in = integer(word(&data, 32)?)?;
    let amount_out = integer(word(&data, 64)?)?;
    ensure!(
        amount_in > 0 && amount_out > 0,
        "zero Crystal trade transfer"
    );
    let (base, quote, side) = if is_buy == 1 {
        (amount_out, amount_in, Side::Buy)
    } else {
        (amount_in, amount_out, Side::Sell)
    };
    let quantity = base as f64 / 10_f64.powi(market.base_decimals as i32);
    let price = quote as f64 / 10_f64.powi(market.quote_decimals as i32) / quantity;
    ensure!(
        price.is_finite() && quantity.is_finite(),
        "invalid normalized Crystal trade"
    );
    Ok(TradeUpdate::new(timestamp, side, price, quantity))
}
