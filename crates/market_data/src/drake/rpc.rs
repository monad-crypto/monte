use super::*;

#[derive(Clone)]
pub(super) struct RpcClient {
    inner: EvmRpcClient,
}

pub(super) struct InstrumentMetadata {
    pub(super) price_precision: u32,
    pub(super) base_decimals: u32,
}

impl RpcClient {
    pub(super) fn evm(&self) -> &EvmRpcClient {
        &self.inner
    }

    pub(super) fn new(http_url: String, ws_url: String, timeout_secs: u64) -> Result<Self> {
        Ok(Self {
            inner: EvmRpcClient::new(http_url, Some(ws_url), timeout_secs)?,
        })
    }

    pub(super) async fn order_book_for_market(
        &self,
        common_helper: Address20,
        market_id: u64,
    ) -> Result<Address20> {
        let response: String = self
            .inner
            .rpc(
                "eth_call",
                json!([
                    {
                        "to": address_hex(&common_helper),
                        "data": encode_uint_call(GET_ORDER_BOOK_BY_INST_ID_SELECTOR, market_id),
                    },
                    "latest"
                ]),
            )
            .await
            .with_context(|| format!("failed to call getOrderBookByInstId({market_id})"))?;
        let words = abi_words(&response)?;
        ensure_words(&words, 1, "getOrderBookByInstId")?;
        let address = word_to_address(&words[0])?;
        if address == [0u8; 20] {
            bail!("Drake getOrderBookByInstId({market_id}) returned zero address");
        }
        Ok(address)
    }

    pub(super) async fn instrument_metadata(
        &self,
        platform_manager: Address20,
        market_id: u64,
    ) -> Result<InstrumentMetadata> {
        if market_id > u16::MAX as u64 {
            bail!("Drake instrument({market_id}) does not fit uint16");
        }
        let response: String = self
            .inner
            .rpc(
                "eth_call",
                json!([
                    {
                        "to": address_hex(&platform_manager),
                        "data": encode_uint_call(INSTRUMENT_SELECTOR, market_id),
                    },
                    "latest"
                ]),
            )
            .await
            .with_context(|| format!("failed to call instrument({market_id})"))?;
        let words = abi_words(&response)?;
        ensure_words(&words, 16, "instrument")?;
        Ok(InstrumentMetadata {
            base_decimals: word_to_u32(&words[7])?,
            price_precision: word_to_u32(&words[8])?,
        })
    }

    pub(super) async fn top_n_orders(
        &self,
        order_book: Address20,
        side: KnownSide,
        depth: u64,
        block_number: u64,
    ) -> Result<Vec<HistoricalBookOrder>> {
        let selector = match side {
            KnownSide::Buy => GET_TOP_N_BUY_ORDERS_SELECTOR,
            KnownSide::Sell => GET_TOP_N_SELL_ORDERS_SELECTOR,
        };
        let response: String = self
            .inner
            .rpc(
                "eth_call",
                json!([
                    {
                        "to": address_hex(&order_book),
                        "data": encode_uint_call(selector, depth),
                    },
                    to_hex_quantity(block_number),
                ]),
            )
            .await
            .with_context(|| {
                format!(
                    "failed to call Drake top-N {side:?} orders for {} at block {block_number}",
                    address_hex(&order_book)
                )
            })?;
        decode_top_n_orders_response(&response, side).with_context(|| {
            format!(
                "failed to decode Drake top-N {side:?} orders for {} at block {block_number}",
                address_hex(&order_book)
            )
        })
    }
}

fn decode_top_n_orders_response(data: &str, side: KnownSide) -> Result<Vec<HistoricalBookOrder>> {
    let words = abi_words(data)?;
    ensure_words(&words, 1, "TopNOrders")?;
    let tuple_decode = word_offset_index(&words, 0, 0, "TopNOrders tuple")
        .and_then(|tuple_start| decode_top_n_orders_tuple(&words, tuple_start, side));
    match tuple_decode {
        Ok(orders) => Ok(orders),
        Err(tuple_error) => decode_top_n_orders_tuple(&words, 0, side)
            .with_context(|| format!("offset tuple decode failed first: {tuple_error:#}")),
    }
}

fn decode_top_n_orders_tuple(
    words: &[Vec<u8>],
    tuple_start: usize,
    side: KnownSide,
) -> Result<Vec<HistoricalBookOrder>> {
    ensure_words(words, tuple_start + 3, "TopNOrders tuple")?;
    let prices_start = word_offset_index(words, tuple_start, tuple_start, "TopNOrders prices")?;
    let amounts_start =
        word_offset_index(words, tuple_start, tuple_start + 1, "TopNOrders amounts")?;
    let details_start =
        word_offset_index(words, tuple_start, tuple_start + 2, "TopNOrders details")?;

    let prices = decode_uint_array(words, prices_start, "TopNOrders prices")?;
    let amounts = decode_uint_array(words, amounts_start, "TopNOrders amounts")?;
    if prices.len() != amounts.len() {
        bail!(
            "TopNOrders prices length {} differs from amounts length {}",
            prices.len(),
            amounts.len()
        );
    }

    let details_len = word_to_usize(&words[details_start])?;
    ensure_words(words, details_start + 1 + details_len, "TopNOrders details")?;
    if prices.len() != details_len {
        bail!(
            "TopNOrders prices length {} differs from details length {details_len}",
            prices.len()
        );
    }

    let mut orders = Vec::new();
    for (level_index, price_raw) in prices.into_iter().enumerate() {
        let level_start = word_offset_index(
            words,
            details_start + 1,
            details_start + 1 + level_index,
            "TopNOrders detail level",
        )?;
        let level_len = word_to_usize(&words[level_start])?;
        let level_words = level_len
            .checked_mul(3)
            .and_then(|value| value.checked_add(level_start + 1))
            .ok_or_else(|| anyhow!("TopNOrders detail level word count overflow"))?;
        ensure_words(words, level_words, "TopNOrders detail level")?;
        for order_index in 0..level_len {
            let base = level_start + 1 + order_index * 3;
            orders.push(HistoricalBookOrder {
                order_id: word_to_u64(&words[base])?,
                portfolio: word_to_address(&words[base + 1])?,
                side,
                price_raw: price_raw.clone(),
                size_raw: word_to_biguint(&words[base + 2])?,
            });
        }
    }
    Ok(orders)
}

fn decode_uint_array(words: &[Vec<u8>], start: usize, label: &str) -> Result<Vec<BigUint>> {
    ensure_words(words, start + 1, label)?;
    let len = word_to_usize(&words[start])?;
    ensure_words(words, start + 1 + len, label)?;
    words[start + 1..start + 1 + len]
        .iter()
        .map(|word| word_to_biguint(word))
        .collect()
}

fn word_offset_index(
    words: &[Vec<u8>],
    base_word: usize,
    offset_word: usize,
    label: &str,
) -> Result<usize> {
    ensure_words(words, offset_word + 1, label)?;
    let offset = word_to_usize(&words[offset_word])?;
    if offset % 32 != 0 {
        bail!("{label} offset {offset} is not word-aligned");
    }
    let index = base_word
        .checked_add(offset / 32)
        .ok_or_else(|| anyhow!("{label} offset overflow"))?;
    ensure_words(words, index + 1, label)?;
    Ok(index)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_top_n_order_tuple_response() {
        let maker1 = "1111111111111111111111111111111111111111";
        let maker2 = "2222222222222222222222222222222222222222";
        let maker3 = "3333333333333333333333333333333333333333";
        let response = format!(
            "0x{}",
            [
                word(0x20),
                word(0x60),
                word(0xc0),
                word(0x120),
                word(2),
                word(1_800_000_000),
                word(1_810_000_000),
                word(2),
                word(100),
                word(200),
                word(2),
                word(0x40),
                word(0xc0),
                word(1),
                word(39),
                address_word(maker1),
                word(100),
                word(2),
                word(40),
                address_word(maker2),
                word(120),
                word(41),
                address_word(maker3),
                word(80),
            ]
            .join("")
        );

        let orders = decode_top_n_orders_response(&response, KnownSide::Buy).unwrap();

        assert_eq!(orders.len(), 3);
        assert_eq!(orders[0].order_id, 39);
        assert_eq!(orders[0].side, KnownSide::Buy);
        assert_eq!(orders[0].price_raw, BigUint::from(1_800_000_000u64));
        assert_eq!(orders[0].size_raw, BigUint::from(100u64));
        assert_eq!(
            orders[0].portfolio,
            parse_address(&format!("0x{maker1}")).unwrap()
        );
        assert_eq!(orders[2].order_id, 41);
        assert_eq!(orders[2].price_raw, BigUint::from(1_810_000_000u64));
        assert_eq!(orders[2].size_raw, BigUint::from(80u64));
    }

    #[test]
    fn decodes_empty_top_n_price_levels() {
        let response = format!(
            "0x{}",
            [
                word(0x20),
                word(0x60),
                word(0x120),
                word(0x1e0),
                word(5),
                word(0),
                word(0),
                word(0),
                word(0),
                word(0),
                word(5),
                word(0),
                word(0),
                word(0),
                word(0),
                word(0),
                word(5),
                word(0xa0),
                word(0xc0),
                word(0xe0),
                word(0x100),
                word(0x120),
                word(0),
                word(0),
                word(0),
                word(0),
                word(0),
            ]
            .join("")
        );

        let orders = decode_top_n_orders_response(&response, KnownSide::Sell).unwrap();

        assert!(orders.is_empty());
    }

    fn word(value: u128) -> String {
        format!("{value:064x}")
    }

    fn address_word(value: &str) -> String {
        format!("{}{}", "0".repeat(24), value)
    }
}
