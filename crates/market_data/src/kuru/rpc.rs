use super::*;

#[derive(Clone)]
pub(super) struct RpcClient {
    inner: EvmRpcClient,
}

impl RpcClient {
    pub(super) fn new(http_url: String, ws_url: String, timeout_secs: u64) -> Result<Self> {
        Ok(Self {
            inner: EvmRpcClient::new(http_url, Some(ws_url), timeout_secs)?,
        })
    }

    pub(super) fn evm(&self) -> &EvmRpcClient {
        &self.inner
    }

    pub(super) async fn market_params(&self, market_address: Address20) -> Result<MarketParams> {
        let response: String = self
            .inner
            .rpc(
                "eth_call",
                json!([
                    {
                        "to": address_hex(&market_address),
                        "data": GET_MARKET_PARAMS_SELECTOR,
                    },
                    "latest"
                ]),
            )
            .await?;

        let words = abi_words(&response)?;
        ensure_words(&words, 11, "getMarketParams")?;
        Ok(MarketParams {
            price_precision: word_to_u64(&words[0])?,
            size_precision: word_to_biguint(&words[1])?,
        })
    }
}
