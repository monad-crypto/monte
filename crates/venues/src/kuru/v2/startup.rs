//! What a KURU2 venue reads from chain before it trades.
use super::*;
use crate::evm::abi::{encode_call, uint_word};
use crate::kuru2::views::{self, MarketParams};

/// Read what a KURU2 market and account need before trading: the market's
/// scales and minimum, which account to trade, that the signer may trade it,
/// and which slots already hold orders.
pub fn fetch_kuru2_params(
    client: &KuruRpcTransactionClient,
    market_address: &str,
    account_id: Option<u64>,
    gas: Kuru2Gas,
) -> Result<KuruOrderBookParams, KuruClientError> {
    let call = |signature: &str, args: &[u128]| -> Result<Vec<u8>, KuruClientError> {
        let words: Vec<_> = args.iter().map(|arg| uint_word(*arg)).collect();
        Ok(client
            .rpc
            .eth_call(market_address, &encode_call(signature, &words))?)
    };
    let word = |data: &[u8], index: usize, field: &str| -> Result<u128, KuruClientError> {
        data.get(index * 32..index * 32 + 32)
            .and_then(word_to_u128)
            .ok_or_else(|| KuruClientError::new(format!("KURU2 {field} is missing or too large")))
    };
    let data = call(views::GET_MARKET_PARAMS, &[])?;
    let market = MarketParams::decode(|index| word(&data, index, "getMarketParams"))?;
    let price_precision = u64::try_from(market.price_precision)
        .map_err(|_| KuruClientError::new("KURU2 pricePrecision exceeds u64"))?;
    let size_precision = market.size_precision;
    let tick_size = u64::try_from(market.tick_size)
        .map_err(|_| KuruClientError::new("KURU2 tickSize exceeds u64"))?;
    let min_quote_notional = market.min_quote_notional;
    let quote_decimals = word(
        &call(views::QUOTE_TOKEN_DECIMALS, &[])?,
        0,
        "quoteTokenDecimals",
    )?;
    let base_size_multiplier = word(
        &call(views::BASE_SIZE_MULTIPLIER, &[])?,
        0,
        "baseSizeMultiplier",
    )?;
    let market_state = word(&call(views::MARKET_STATE, &[])?, 0, "marketState")?;
    if market_state != 0 {
        return Err(KuruClientError::new(format!(
            "KURU2 market {market_address} is not active (marketState {market_state})"
        )));
    }
    let base_decimals = (base_size_multiplier * size_precision).ilog10();

    let account_core =
        format!(
            "0x{}",
            hex::encode(call(views::ACCOUNT_CORE, &[])?.get(12..32).ok_or_else(|| {
                KuruClientError::new("KURU2 accountCore() returned no address")
            })?)
        );
    // AccountCore views take an address argument, so encode by hand.
    let core_call = |signature: &str, words: &[[u8; 32]]| -> Result<Vec<u8>, KuruClientError> {
        Ok(client
            .rpc
            .eth_call(&account_core, &encode_call(signature, words))?)
    };
    let mut signer = [0u8; 32];
    signer[12..].copy_from_slice(&parse_evm_address("signer", &client.address_hex())?);

    let root_of_signer = word(
        &core_call("rootAccountIdOf(address)", &[signer])?,
        0,
        "rootAccountIdOf",
    )?;
    let account_id = match account_id {
        Some(account_id) => account_id,
        None if root_of_signer != 0 => root_of_signer as u64,
        None => {
            return Err(KuruClientError::new(format!(
                "signer {} has no KURU2 account; deposit into AccountCore {account_core} \
                 first or configure venue.account_id",
                client.address_hex()
            )));
        }
    };
    ensure_u40("account_id", account_id)?;
    let trade_permission = word(&core_call("ACCOUNT_PERMISSION_TRADE()", &[])?, 0, "TRADE")?;
    let authorized = word(
        &core_call(
            "isAuthorizedAccountSignerById(uint40,address,uint32)",
            &[
                uint_word(u128::from(account_id)),
                signer,
                uint_word(trade_permission),
            ],
        )?,
        0,
        "isAuthorizedAccountSignerById",
    )? != 0;
    if !authorized {
        return Err(KuruClientError::new(format!(
            "signer {} may not trade KURU2 account {account_id}",
            client.address_hex()
        )));
    }

    let mut occupants = Vec::new();
    for slot in 0..slots::MAX_SLOTS {
        let order_id = word(
            &call(
                views::GET_ORDER_ID,
                &[u128::from(account_id), u128::from(slot)],
            )?,
            0,
            "getOrderId",
        )?;
        if order_id != 0 {
            occupants.push((slot, order_id as u64));
        }
    }
    if !occupants.is_empty() {
        eprintln!(
            "KURU2 account {account_id} already rests {} orders in {market_address}; \
             their slots stay unused until they leave the book: {occupants:?}",
            occupants.len()
        );
    }

    let mut params = KuruOrderBookParams::new(
        price_precision,
        size_precision,
        base_decimals,
        u32::try_from(quote_decimals)
            .map_err(|_| KuruClientError::new("KURU2 quoteTokenDecimals exceeds u32"))?,
    );
    params.protocol = KuruProtocol::V2(Arc::new(Kuru2Context::new(
        account_id,
        market_address,
        tick_size,
        min_quote_notional,
        gas,
        SlotBook::with_occupants(&occupants),
    )));
    Ok(params)
}
