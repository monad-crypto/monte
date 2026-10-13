use anyhow::{Context, Result, anyhow, bail};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde::Deserialize;
use serde_json::{Value as JsonValue, json};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::Duration;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

pub type NewHeadsWebSocket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

#[derive(Clone)]
pub struct EvmRpcClient {
    http: Client,
    http_url: String,
    ws_url: Option<String>,
}

impl EvmRpcClient {
    pub fn new(http_url: String, ws_url: Option<String>, timeout_secs: u64) -> Result<Self> {
        let http = Client::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .build()
            .context("failed to build reqwest client")?;
        Ok(Self {
            http,
            http_url,
            ws_url,
        })
    }

    pub async fn rpc<T: for<'de> Deserialize<'de>>(
        &self,
        method: &str,
        params: JsonValue,
    ) -> Result<T> {
        let payload = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params,
        });

        // Providers rate-limit bursts (for example the on-chain order-book seed
        // walk). Retry HTTP 429 a few times with exponential backoff.
        let mut delay_ms = 200;
        let (status, body) = loop {
            let response = self
                .http
                .post(&self.http_url)
                .json(&payload)
                .send()
                .await
                .with_context(|| format!("rpc send failed for {method}"))?;
            let status = response.status();
            let body = response
                .text()
                .await
                .with_context(|| format!("rpc body read failed for {method}"))?;
            if status.as_u16() == 429 && delay_ms <= 6_400 {
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                delay_ms *= 2;
                continue;
            }
            break (status, body);
        };
        if !status.is_success() {
            bail!("rpc {method} failed with HTTP {status}: {body}");
        }

        let envelope: RpcEnvelope<T> = serde_json::from_str(&body)
            .with_context(|| format!("rpc response decode failed for {method}: {body}"))?;
        if let Some(error) = envelope.error {
            bail!(
                "rpc {method} returned error {}: {}",
                error.code,
                error.message
            );
        }

        envelope
            .result
            .ok_or_else(|| anyhow!("rpc {method} returned no result"))
    }

    pub async fn block_number(&self) -> Result<u64> {
        let result: String = self.rpc("eth_blockNumber", json!([])).await?;
        parse_hex_u64(&result)
    }

    pub async fn logs(
        &self,
        address_hex: &str,
        topics0: &[&str],
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<RpcLog>> {
        let mut logs: Vec<RpcLog> = self
            .rpc(
                "eth_getLogs",
                json!([{
                    "address": address_hex,
                    "fromBlock": to_hex_quantity(from_block),
                    "toBlock": to_hex_quantity(to_block),
                    "topics": [topics0],
                }]),
            )
            .await?;
        stamp_received_timestamp(&mut logs);
        Ok(logs)
    }

    pub async fn logs_for_address(
        &self,
        address_hex: &str,
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<RpcLog>> {
        let mut logs: Vec<RpcLog> = self
            .rpc(
                "eth_getLogs",
                json!([{
                    "address": address_hex,
                    "fromBlock": to_hex_quantity(from_block),
                    "toBlock": to_hex_quantity(to_block),
                }]),
            )
            .await?;
        stamp_received_timestamp(&mut logs);
        Ok(logs)
    }

    pub async fn block_info(&self, block_number: u64) -> Result<RpcBlockInfo> {
        let block: RpcBlock = self
            .rpc(
                "eth_getBlockByNumber",
                json!([to_hex_quantity(block_number), false]),
            )
            .await?;
        Ok(RpcBlockInfo {
            timestamp_ns: hex_seconds_to_ns(&block.timestamp)?,
        })
    }

    pub fn has_websocket(&self) -> bool {
        self.ws_url.is_some()
    }

    /// Number and hash of the chain's latest finalized block.
    pub async fn finalized_head(&self) -> Result<(u64, String)> {
        let block: RpcHead = self
            .rpc("eth_getBlockByNumber", json!(["finalized", false]))
            .await?;
        Ok((parse_hex_u64(&block.number)?, block.hash))
    }

    pub async fn subscribe_new_heads(&self) -> Result<(NewHeadsWebSocket, String)> {
        self.subscribe(json!(["newHeads"])).await
    }

    /// Open a websocket and `eth_subscribe` with `params`, returning the
    /// socket and subscription id.
    pub async fn subscribe(&self, params: JsonValue) -> Result<(NewHeadsWebSocket, String)> {
        let ws_url = self
            .ws_url
            .as_ref()
            .ok_or_else(|| anyhow!("websocket RPC URL is not configured"))?;
        let (mut ws, _) = connect_async(ws_url.clone())
            .await
            .context("failed to connect websocket")?;

        ws.send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_subscribe",
                "params": params,
            })
            .to_string()
            .into(),
        ))
        .await
        .context("failed to send eth_subscribe")?;

        while let Some(message) = ws.next().await {
            let message = message.context("websocket read error during subscribe")?;
            if let Message::Text(text) = message {
                let response: WsSubscribeResponse = serde_json::from_str(&text)
                    .with_context(|| format!("failed to decode subscribe response: {text}"))?;
                if let Some(error) = response.error {
                    bail!("eth_subscribe failed: {} {}", error.code, error.message);
                }
                if let Some(result) = response.result {
                    return Ok((ws, result));
                }
            }
        }

        bail!("websocket closed before subscription completed")
    }
}

fn stamp_received_timestamp(logs: &mut [RpcLog]) {
    let received_timestamp_ns = now_timestamp_ns();
    for log in logs {
        log.received_timestamp_ns = Some(received_timestamp_ns);
    }
}

fn now_timestamp_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos().min(i64::MAX as u128) as i64)
        .unwrap_or(0)
}

#[derive(Clone)]
pub struct RpcBlockInfo {
    pub timestamp_ns: i64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcLog {
    #[serde(default)]
    pub address: Option<String>,
    pub topics: Vec<String>,
    pub data: String,
    pub block_number: String,
    pub transaction_index: String,
    pub log_index: String,
    pub transaction_hash: String,
    pub block_hash: Option<String>,
    pub block_timestamp: Option<String>,
    pub removed: Option<bool>,
    #[serde(skip)]
    pub received_timestamp_ns: Option<i64>,
}

pub fn parse_new_head_message(message: Message, subscription_id: &str) -> Result<Option<u64>> {
    match message {
        Message::Text(text) => {
            let value: JsonValue = serde_json::from_str(&text)
                .with_context(|| format!("failed to decode websocket message: {text}"))?;

            if value.get("result").is_some() && value.get("id").is_some() {
                return Ok(None);
            }
            if value.get("method").and_then(JsonValue::as_str) != Some("eth_subscription") {
                return Ok(None);
            }

            let notification: WsNotification =
                serde_json::from_value(value).context("failed to decode head notification")?;
            if notification.params.subscription != subscription_id {
                return Ok(None);
            }
            let number = notification
                .params
                .result
                .number
                .ok_or_else(|| anyhow!("newHeads notification missing block number"))?;
            Ok(Some(parse_hex_u64(&number)?))
        }
        Message::Ping(_) | Message::Pong(_) => Ok(None),
        Message::Binary(_) => Ok(None),
        Message::Frame(_) => Ok(None),
        Message::Close(frame) => bail!("websocket closed: {frame:?}"),
    }
}

pub fn to_hex_quantity(value: u64) -> String {
    format!("0x{value:x}")
}

pub fn parse_hex_u64(value: &str) -> Result<u64> {
    let trimmed = value.trim_start_matches("0x");
    u64::from_str_radix(trimmed, 16).with_context(|| format!("invalid hex quantity {value}"))
}

pub fn hex_seconds_to_ns(value: &str) -> Result<i64> {
    let seconds = parse_hex_u64(value)?;
    seconds
        .checked_mul(1_000_000_000)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or_else(|| anyhow!("timestamp seconds overflow: {seconds}"))
}

#[derive(Deserialize)]
struct RpcEnvelope<T> {
    result: Option<T>,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct RpcError {
    code: i64,
    message: String,
}

#[derive(Deserialize)]
struct RpcBlock {
    timestamp: String,
}

#[derive(Deserialize)]
struct RpcHead {
    number: String,
    hash: String,
}

#[derive(Deserialize)]
struct WsSubscribeResponse {
    result: Option<String>,
    error: Option<RpcError>,
}

#[derive(Deserialize)]
struct WsNotification {
    params: WsNotificationParams,
}

#[derive(Deserialize)]
struct WsNotificationParams {
    subscription: String,
    result: WsHeadResult,
}

#[derive(Deserialize)]
struct WsHeadResult {
    number: Option<String>,
}
