//! The OrderBook views capture reads: market scales, to check the config, and
//! `getL2Book`, to check the book.
use super::Kuru2Market;
use super::book::Levels;
use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, bail, ensure};
use serde_json::json;
use sha3::{Digest, Keccak256};

fn selector(signature: &str) -> String {
    format!(
        "0x{}",
        hex::encode(&Keccak256::digest(signature.as_bytes())[..4])
    )
}

async fn call(rpc: &EvmRpcClient, to: &str, data: String, block: &str) -> Result<Vec<u8>> {
    let result: String = rpc
        .rpc("eth_call", json!([{"to": to, "data": data}, block]))
        .await?;
    hex::decode(result.trim_start_matches("0x")).context("invalid eth_call result")
}

fn word(data: &[u8], index: usize) -> Result<u128> {
    let word = data
        .get(index * 32..index * 32 + 32)
        .with_context(|| format!("eth_call result has no word {index}"))?;
    ensure!(
        word[..16].iter().all(|byte| *byte == 0),
        "eth_call word {index} exceeds u128"
    );
    Ok(u128::from_be_bytes(word[16..].try_into()?))
}

async fn view(rpc: &EvmRpcClient, market: &Kuru2Market, signature: &str) -> Result<u128> {
    word(
        &call(rpc, &market.address, selector(signature), "latest").await?,
        0,
    )
}

/// Fail unless `market`'s configured scales are the chain's. A wrong scale
/// would archive every price and size wrongly without any other symptom.
pub(crate) async fn check_market(rpc: &EvmRpcClient, market: &Kuru2Market) -> Result<()> {
    let params = call(
        rpc,
        &market.address,
        selector("getMarketParams()"),
        "latest",
    )
    .await?;
    let chain = [
        (
            "price_precision",
            word(&params, 0)?,
            u128::from(market.price_precision),
        ),
        ("size_precision", word(&params, 1)?, market.size_precision()),
        ("tick_size", word(&params, 2)?, u128::from(market.tick_size)),
        (
            "quote_decimals",
            view(rpc, market, "quoteTokenDecimals()").await?,
            u128::from(market.quote_decimals),
        ),
        (
            "base_size_multiplier",
            view(rpc, market, "baseSizeMultiplier()").await?,
            market.base_size_multiplier(),
        ),
        (
            "passive_spread_ticks",
            view(rpc, market, "passiveSpreadTicks()").await?,
            u128::from(market.passive_spread_ticks),
        ),
    ];
    for (name, on_chain, configured) in chain {
        if on_chain != configured {
            bail!(
                "KURU2 {}: configured {name} {configured} but the chain has {on_chain}",
                market.symbol
            );
        }
    }
    Ok(())
}

/// The top `levels` of visible depth per side after block `block`, as raw
/// `(price, size)` best first, from `getL2Book`.
pub(crate) async fn l2_book(
    rpc: &EvmRpcClient,
    market: &Kuru2Market,
    levels: usize,
    block: u64,
) -> Result<(Levels, Levels)> {
    let data = format!("{}{:064x}", selector("getL2Book(uint256)"), levels);
    let result = call(rpc, &market.address, data, &format!("0x{block:x}")).await?;
    let array = |head: usize| -> Result<Vec<u128>> {
        let offset = usize::try_from(word(&result, head)?)? / 32;
        let length = usize::try_from(word(&result, offset)?)?;
        (0..length)
            .map(|index| word(&result, offset + 1 + index))
            .collect()
    };
    let side = |prices: Vec<u128>, sizes: Vec<u128>| -> Levels {
        // The view pads to `levels` with zeros.
        prices
            .into_iter()
            .zip(sizes)
            .filter(|(_, size)| *size > 0)
            .map(|(price, size)| (price as u64, size))
            .collect()
    };
    Ok((side(array(0)?, array(1)?), side(array(2)?, array(3)?)))
}
