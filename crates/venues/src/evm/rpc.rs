//! Blocking JSON-RPC over HTTP. Errors never echo the endpoint URL, which may
//! embed an API key.

use super::EvmError;
use super::hex::{decode_hex_data, hex_data, parse_hex_u64, parse_hex_u128};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::Duration;

/// A failed JSON-RPC call. `may_be_live` is set when the request may have
/// reached the node without a usable answer, so a sent transaction must still
/// be polled. `code` is the JSON-RPC error code when the node answered with an
/// error, and `data` its error data, such as a revert's.
#[derive(Debug)]
pub(crate) struct RpcCallError {
    pub(crate) message: String,
    pub(crate) may_be_live: bool,
    pub(crate) code: Option<i64>,
    pub(crate) data: Option<Value>,
}

impl From<RpcCallError> for EvmError {
    fn from(error: RpcCallError) -> Self {
        EvmError(error.message)
    }
}

impl From<RpcCallError> for algo_mm_execution::ExecutionError {
    fn from(error: RpcCallError) -> Self {
        Self::new(error.message)
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: Option<T>,
    error: Option<NodeError>,
}

#[derive(Deserialize)]
struct NodeError {
    code: i64,
    message: String,
    #[serde(default)]
    data: Option<Value>,
}

/// One JSON-RPC call; `Ok(None)` when the node answers with a null result.
pub(crate) fn post_json_rpc<T: for<'de> Deserialize<'de>>(
    http: &reqwest::blocking::Client,
    url: &str,
    method: &str,
    params: Value,
) -> Result<Option<T>, RpcCallError> {
    post_json_rpc_with_timeout(http, url, method, params, None)
}

/// [`post_json_rpc`] with a timeout for this request only.
pub(crate) fn post_json_rpc_with_timeout<T: for<'de> Deserialize<'de>>(
    http: &reqwest::blocking::Client,
    url: &str,
    method: &str,
    params: Value,
    timeout: Option<Duration>,
) -> Result<Option<T>, RpcCallError> {
    let error = |message: String, may_be_live: bool| RpcCallError {
        message,
        may_be_live,
        code: None,
        data: None,
    };
    let payload = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let mut request = http.post(url).json(&payload);
    if let Some(timeout) = timeout {
        request = request.timeout(timeout);
    }
    let response = request.send().map_err(|e| {
        let may_be_live = !e.is_connect();
        error(
            format!("rpc {method} send failed: {}", e.without_url()),
            may_be_live,
        )
    })?;
    let status = response.status();
    let body = response.text().map_err(|e| {
        error(
            format!("rpc {method} body read failed: {}", e.without_url()),
            true,
        )
    })?;
    if !status.is_success() {
        return Err(error(
            format!("rpc {method} failed with HTTP {status}: {body}"),
            status.is_server_error(),
        ));
    }
    let envelope: Envelope<T> = serde_json::from_str(&body)
        .map_err(|e| error(format!("rpc {method} decode failed: {e}: {body}"), true))?;
    if let Some(node_error) = envelope.error {
        return Err(RpcCallError {
            message: format!(
                "rpc {method} returned error {}: {}",
                node_error.code, node_error.message
            ),
            may_be_live: false,
            code: Some(node_error.code),
            data: node_error.data,
        });
    }
    Ok(envelope.result)
}

/// A JSON-RPC endpoint and the HTTP client that reaches it. Cloning shares the
/// client's connection pool.
#[derive(Clone)]
pub(crate) struct JsonRpc {
    http: reqwest::blocking::Client,
    url: String,
}

impl JsonRpc {
    pub(crate) fn new(url: impl Into<String>, timeout: Option<Duration>) -> Result<Self, EvmError> {
        let mut builder = reqwest::blocking::Client::builder();
        if let Some(timeout) = timeout {
            builder = builder.timeout(timeout);
        }
        let http = builder
            .build()
            .map_err(|_| EvmError::new("cannot build JSON-RPC client"))?;
        Ok(Self {
            http,
            url: url.into(),
        })
    }

    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    pub(crate) fn http(&self) -> &reqwest::blocking::Client {
        &self.http
    }

    pub(crate) fn nullable<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<Option<T>, RpcCallError> {
        post_json_rpc(&self.http, &self.url, method, params)
    }

    pub(crate) fn call<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: Value,
    ) -> Result<T, EvmError> {
        self.nullable(method, params)?
            .ok_or_else(|| EvmError::new(format!("rpc {method} returned no result")))
    }

    pub(crate) fn hex_u64(&self, method: &str, params: Value) -> Result<u64, EvmError> {
        parse_hex_u64(&self.call::<String>(method, params)?)
    }

    pub(crate) fn hex_u128(&self, method: &str, params: Value) -> Result<u128, EvmError> {
        parse_hex_u128(&self.call::<String>(method, params)?)
    }

    /// `eth_call` against `to` at the latest block.
    pub(crate) fn eth_call(&self, to: &str, data: &[u8]) -> Result<Vec<u8>, EvmError> {
        self.eth_call_at(to, data, "latest")
    }

    /// `eth_call` against `to` at `block`: a tag such as `"latest"`, or a
    /// hex block number.
    pub(crate) fn eth_call_at(
        &self,
        to: &str,
        data: &[u8],
        block: &str,
    ) -> Result<Vec<u8>, EvmError> {
        let result: String = self.call(
            "eth_call",
            json!([{"to": to, "data": hex_data(data)}, block]),
        )?;
        decode_hex_data(&result)
    }

    /// [`Self::eth_call`], with a revert that carries data, such as a custom
    /// error, as `Ok(Err(data))`.
    pub(crate) fn try_eth_call(
        &self,
        to: &str,
        data: &[u8],
    ) -> Result<Result<Vec<u8>, Vec<u8>>, EvmError> {
        let params = json!([{"to": to, "data": hex_data(data)}, "latest"]);
        match self.nullable::<String>("eth_call", params) {
            Ok(Some(result)) => Ok(Ok(decode_hex_data(&result)?)),
            Ok(None) => Err(EvmError::new("rpc eth_call returned no result")),
            Err(RpcCallError {
                data: Some(Value::String(revert)),
                ..
            }) => Ok(Err(decode_hex_data(&revert)?)),
            Err(error) => Err(error.into()),
        }
    }
}
