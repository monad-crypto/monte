//! Where the engine reads logs and block headers from.
use super::BlockRef;
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64, to_hex_quantity};
use anyhow::{Context, Result};
use serde_json::{Value as JsonValue, json};
use std::{cell::RefCell, collections::BTreeMap, future::Future, time::Duration};

pub(crate) trait LogSource {
    /// Logs matching any of `filters` in `[from, to]`, in chain order.
    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>>;
    async fn block(&self, number: u64) -> Result<BlockRef>;
}

/// Whether an RPC error means the node has not caught up to the requested block
/// yet. Load-balanced endpoints sometimes serve a block's header before its
/// state; the same call succeeds moments later.
pub(crate) fn is_state_lag(error: &anyhow::Error) -> bool {
    let message = format!("{error:#}");
    message.contains("Block requested not found") || message.contains("historical state")
}

/// Retry `attempt` after each delay while it fails with [`is_state_lag`].
pub(crate) async fn retry_state_lag<T, F, Fut>(mut attempt: F, delays: &[Duration]) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T>>,
{
    for delay in delays {
        match attempt().await {
            Err(error) if is_state_lag(&error) => tokio::time::sleep(*delay).await,
            result => return result,
        }
    }
    attempt().await
}

pub(crate) const STATE_LAG_DELAYS: [Duration; 5] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
    Duration::from_secs(8),
    Duration::from_secs(16),
];

/// Sort key for chain order.
pub(crate) fn log_position(log: &RpcLog) -> (u64, u64, u64) {
    let parse = |value: &str| parse_hex_u64(value).unwrap_or(0);
    (
        parse(&log.block_number),
        parse(&log.transaction_index),
        parse(&log.log_index),
    )
}

const BLOCK_CACHE_LIMIT: usize = 4_096;

/// Logs and headers over JSON-RPC, with a bounded header cache.
pub(crate) struct RpcLogSource {
    rpc: EvmRpcClient,
    blocks: RefCell<BTreeMap<u64, BlockRef>>,
}

impl RpcLogSource {
    pub(crate) fn new(rpc: EvmRpcClient) -> Self {
        Self {
            rpc,
            blocks: RefCell::new(BTreeMap::new()),
        }
    }
}

impl LogSource for RpcLogSource {
    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        let mut logs = Vec::new();
        for filter in filters {
            let mut filter = filter.clone();
            filter["fromBlock"] = json!(to_hex_quantity(from));
            filter["toBlock"] = json!(to_hex_quantity(to));
            let request = || self.rpc.rpc::<Vec<RpcLog>>("eth_getLogs", json!([filter]));
            logs.extend(retry_state_lag(request, &STATE_LAG_DELAYS).await?);
        }
        logs.retain(|log| log.removed != Some(true));
        logs.sort_by_key(log_position);
        Ok(logs)
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        if let Some(block) = self.blocks.borrow().get(&number) {
            return Ok(block.clone());
        }
        let request = || {
            self.rpc.rpc::<JsonValue>(
                "eth_getBlockByNumber",
                json!([to_hex_quantity(number), false]),
            )
        };
        let header = retry_state_lag(request, &STATE_LAG_DELAYS).await?;
        let block = BlockRef {
            number,
            hash: header["hash"]
                .as_str()
                .context("missing block hash")?
                .to_owned(),
            timestamp_ns: i64::try_from(parse_hex_u64(
                header["timestamp"].as_str().context("missing timestamp")?,
            )?)?
            .checked_mul(1_000_000_000)
            .context("block timestamp overflow")?,
        };
        let mut blocks = self.blocks.borrow_mut();
        blocks.insert(number, block.clone());
        while blocks.len() > BLOCK_CACHE_LIMIT {
            blocks.pop_first();
        }
        Ok(block)
    }
}
