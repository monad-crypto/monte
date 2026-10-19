//! What a KURU2 venue reads from chain before it trades.
use super::*;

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
        let mut data = function_selector(signature).to_vec();
        for arg in args {
            push_word_u128(&mut data, *arg);
        }
        let result: String = client.rpc(
            "eth_call",
            json!([{"to": market_address, "data": hex_data(&data)}, "latest"]),
        )?;
        decode_hex_data(&result)
    };
    let word = |data: &[u8], index: usize, field: &str| -> Result<u128, KuruClientError> {
        data.get(index * 32..index * 32 + 32)
            .and_then(word_to_u128)
            .ok_or_else(|| KuruClientError::new(format!("KURU2 {field} is missing or too large")))
    };
    let market = call("getMarketParams()", &[])?;
    let price_precision = u64::try_from(word(&market, 0, "pricePrecision")?)
        .map_err(|_| KuruClientError::new("KURU2 pricePrecision exceeds u64"))?;
    let size_precision = word(&market, 1, "sizePrecision")?;
    let tick_size = u64::try_from(word(&market, 2, "tickSize")?)
        .map_err(|_| KuruClientError::new("KURU2 tickSize exceeds u64"))?;
    let min_quote_notional = word(&market, 3, "minQuoteNotional")?;
    let quote_decimals = word(&call("quoteTokenDecimals()", &[])?, 0, "quoteTokenDecimals")?;
    let base_size_multiplier = word(&call("baseSizeMultiplier()", &[])?, 0, "baseSizeMultiplier")?;
    let market_state = word(&call("marketState()", &[])?, 0, "marketState")?;
    if market_state != 0 {
        return Err(KuruClientError::new(format!(
            "KURU2 market {market_address} is not active (marketState {market_state})"
        )));
    }
    let base_decimals = (base_size_multiplier * size_precision).ilog10();

    let account_core =
        format!(
            "0x{}",
            hex::encode(call("accountCore()", &[])?.get(12..32).ok_or_else(|| {
                KuruClientError::new("KURU2 accountCore() returned no address")
            })?)
        );
    // AccountCore views take an address argument, so encode by hand.
    let core_call = |signature: &str, words: &[[u8; 32]]| -> Result<Vec<u8>, KuruClientError> {
        let mut data = function_selector(signature).to_vec();
        for word in words {
            data.extend_from_slice(word);
        }
        let result: String = client.rpc(
            "eth_call",
            json!([{"to": account_core, "data": hex_data(&data)}, "latest"]),
        )?;
        decode_hex_data(&result)
    };
    let uint_word = |value: u128| {
        let mut word = [0u8; 32];
        word[16..].copy_from_slice(&value.to_be_bytes());
        word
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
                "getOrderId(uint40,uint8)",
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
