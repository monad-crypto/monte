use super::*;

pub(super) async fn prepare_markets(rpc: &RpcClient, config: &Config) -> Result<Vec<MarketConfig>> {
    let mut markets = Vec::with_capacity(config.markets.len());
    for market in &config.markets {
        let default_scales = default_market_scales(market.id)?;
        let metadata = if market.price_scale.is_some() && market.size_scale.is_some() {
            None
        } else {
            Some(
                rpc.instrument_metadata(config.platform_manager_address, market.id)
                    .await
                    .with_context(|| {
                        format!("failed to load Drake instrument metadata for {}", market.id)
                    })?,
            )
        };
        let order_book_address = match market.order_book_address {
            Some(address) => address,
            None => rpc
                .order_book_for_market(config.common_helper_address, market.id)
                .await
                .with_context(|| format!("failed to load Drake order book for {}", market.id))?,
        };
        markets.push(MarketConfig {
            id: market.id,
            symbol: market.symbol.clone(),
            order_book_address,
            price_scale: market
                .price_scale
                .clone()
                .or_else(|| default_scales.as_ref().map(|(price, _)| price.clone()))
                .or_else(|| {
                    metadata.as_ref().and_then(|metadata| {
                        Scale::from_denominator(BigUint::from(10u32).pow(metadata.price_precision))
                            .ok()
                    })
                })
                .context("Drake price scale missing")?,
            size_scale: market
                .size_scale
                .clone()
                .or_else(|| default_scales.as_ref().map(|(_, size)| size.clone()))
                .or_else(|| {
                    metadata.as_ref().and_then(|metadata| {
                        Scale::from_denominator(BigUint::from(10u32).pow(metadata.base_decimals))
                            .ok()
                    })
                })
                .context("Drake size scale missing")?,
        });
    }
    Ok(markets)
}

pub(super) fn default_market_scales(market_id: u64) -> Result<Option<(Scale, Scale)>> {
    let price = match market_id {
        1..=4 => Scale::from_denominator(BigUint::from(1_000_000u64))?,
        _ => return Ok(None),
    };
    let size = Scale::from_denominator(BigUint::from(10_000u64))?;
    Ok(Some((price, size)))
}
