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

    pub(super) async fn finalized_block(&self) -> Result<u64> {
        Ok(self.inner.finalized_head().await?.0)
    }

    pub(super) fn evm(&self) -> &EvmRpcClient {
        &self.inner
    }

    pub(super) async fn logs(
        &self,
        address: Address20,
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<RpcLog>> {
        self.inner
            .logs(
                &address_hex(&address),
                KURU_MARKET_EVENT_TOPIC0S,
                from_block,
                to_block,
            )
            .await
    }

    pub(super) async fn block_info(&self, block_number: u64) -> Result<BlockInfo> {
        self.inner.block_info(block_number).await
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
