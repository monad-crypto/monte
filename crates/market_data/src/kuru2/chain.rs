//! The OrderBook views recording reads: market scales, to check the config, and
//! `getL2Book`, to check the book.
use super::Kuru2Market;
use super::book::Levels;
use crate::evm_abi::word_u128 as word;
use crate::evm_rpc::EvmRpcClient;
use algo_mm_venues::evm::abi::function_selector_hex as selector;
use algo_mm_venues::kuru2::views::{self, MarketParams};
use anyhow::{Result, bail};
use serde_json::{Value as JsonValue, json};

async fn call(rpc: &EvmRpcClient, to: &str, data: &str, block: JsonValue) -> Result<Vec<u8>> {
    rpc.eth_call(to, data, block).await
}

async fn view(rpc: &EvmRpcClient, market: &Kuru2Market, signature: &str) -> Result<u128> {
    word(
        &call(rpc, &market.address, &selector(signature), json!("latest")).await?,
        0,
    )
}

/// Fail unless `market`'s configured scales are the chain's. A wrong scale
/// would archive every price and size wrongly without any other symptom.
pub(crate) async fn check_market(rpc: &EvmRpcClient, market: &Kuru2Market) -> Result<()> {
    let data = call(
        rpc,
        &market.address,
        &selector(views::GET_MARKET_PARAMS),
        json!("latest"),
    )
    .await?;
    let params = MarketParams::decode(|index| word(&data, index))?;
    let chain = [
        (
            "price_precision",
            params.price_precision,
            u128::from(market.price_precision),
        ),
        (
            "size_precision",
            params.size_precision,
            market.size_precision(),
        ),
        ("tick_size", params.tick_size, u128::from(market.tick_size)),
        (
            "quote_decimals",
            view(rpc, market, views::QUOTE_TOKEN_DECIMALS).await?,
            u128::from(market.quote_decimals),
        ),
        (
            "base_size_multiplier",
            view(rpc, market, views::BASE_SIZE_MULTIPLIER).await?,
            market.base_size_multiplier(),
        ),
        (
            "passive_spread_ticks",
            view(rpc, market, views::PASSIVE_SPREAD_TICKS).await?,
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
    let data = format!("{}{:064x}", selector(views::GET_L2_BOOK), levels);
    let result = call(rpc, &market.address, &data, json!(format!("0x{block:x}"))).await?;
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
