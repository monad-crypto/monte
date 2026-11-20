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
}
