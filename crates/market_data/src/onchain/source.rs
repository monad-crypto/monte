//! Where the engine reads logs and block headers from.
use super::BlockRef;
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64, to_hex_quantity};
use anyhow::{Context, Result, bail};
use serde_json::{Value as JsonValue, json};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::Future,
    time::Duration,
};

pub(crate) trait LogSource {
    /// Logs matching any of `filters` in `[from, to]`, in chain order.
    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>>;
    async fn block(&self, number: u64) -> Result<BlockRef>;

    /// Warm the header cache for `[from, to]`, which the engine is about to
    /// walk.
    ///
    /// Blocks carrying logs already arrive with their timestamp, but a venue
    /// with scheduled work -- a Perpl order expiry -- also needs headers for
    /// blocks that have none, and so does the window-boundary search. Fetched
    /// one at a time those dominate a backfill. This is only ever an
    /// optimisation: whatever it does not cache, [`Self::block`] still fetches.
    async fn prefetch_blocks(&self, _from: u64, _to: u64) -> Result<()> {
        Ok(())
    }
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
/// Headers per batched request. Providers cap how many calls one JSON-RPC
/// batch may carry, and `BATCH_BLOCKS` is 100 in production, so a batch is
/// normally a single request.
const HEADER_BATCH: usize = 100;

/// A header as the engine needs it, or `None` if the provider left out a field
/// a `BlockRef` requires. A prefetch skips those; a direct fetch reports them.
fn block_ref_from_header(number: u64, header: &JsonValue) -> Option<BlockRef> {
    let seconds = parse_hex_u64(header["timestamp"].as_str()?).ok()?;
    Some(BlockRef {
        number,
        hash: header["hash"].as_str()?.to_owned(),
        timestamp_ns: i64::try_from(seconds).ok()?.checked_mul(1_000_000_000)?,
    })
}

/// Logs and headers over JSON-RPC, with a bounded header cache.
pub(crate) struct RpcLogSource {
    rpc: EvmRpcClient,
    blocks: RefCell<BTreeMap<u64, BlockRef>>,
    /// Set once a prefetch fails, so an endpoint that will not batch costs one
    /// failed request rather than one per batch. Headers then come from
    /// [`LogSource::block`] one at a time, exactly as before.
    prefetch_off: Cell<bool>,
}

impl RpcLogSource {
    pub(crate) fn new(rpc: EvmRpcClient) -> Self {
        Self {
            rpc,
            blocks: RefCell::new(BTreeMap::new()),
            prefetch_off: Cell::new(false),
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
        let block = block_ref_from_header(number, &header)
            .with_context(|| format!("block {number} header is missing a hash or timestamp"))?;
        let mut blocks = self.blocks.borrow_mut();
        blocks.insert(number, block.clone());
        while blocks.len() > BLOCK_CACHE_LIMIT {
            blocks.pop_first();
        }
        Ok(block)
    }

    async fn prefetch_blocks(&self, from: u64, to: u64) -> Result<()> {
        // A range that cannot fit would evict itself as it loads.
        if self.prefetch_off.get() || to < from || (to - from) as usize >= BLOCK_CACHE_LIMIT {
            return Ok(());
        }
        let missing: Vec<u64> = {
            let blocks = self.blocks.borrow();
            (from..=to)
                .filter(|number| !blocks.contains_key(number))
                .collect()
        };
        for chunk in missing.chunks(HEADER_BATCH) {
            let params: Vec<JsonValue> = chunk
                .iter()
                .map(|number| json!([to_hex_quantity(*number), false]))
                .collect();
            let request = || {
                self.rpc
                    .rpc_batch::<JsonValue>("eth_getBlockByNumber", &params)
            };
            // Only ever an optimisation: a provider that cannot answer a
            // batch must not stop recording, because `block` still works.
            let headers = match retry_state_lag(request, &STATE_LAG_DELAYS).await {
                Ok(headers) => headers,
                Err(error) => {
                    eprintln!(
                        "rpc eth_getBlockByNumber: batched header prefetch failed ({error:#}); \
                         falling back to one request per header"
                    );
                    self.prefetch_off.set(true);
                    return Ok(());
                }
            };
            let mut blocks = self.blocks.borrow_mut();
            for (number, header) in chunk.iter().zip(headers) {
                let Some(block) = header
                    .as_ref()
                    .and_then(|header| block_ref_from_header(*number, header))
                else {
                    continue;
                };
                blocks.insert(*number, block);
            }
            while blocks.len() > BLOCK_CACHE_LIMIT {
                blocks.pop_first();
            }
        }
        Ok(())
    }
}

/// Logs from a ClickHouse mirror of the chain, with block headers still from
/// JSON-RPC. Bounded backfills can read years of logs this way far faster than
/// `eth_getLogs` allows.
pub(crate) struct ClickHouseLogSource {
    clickhouse: crate::clickhouse::ClickHouseClient,
    blocks: RpcLogSource,
    /// Headers from the mirror's `blocks` table, so a backfill makes no
    /// JSON-RPC round trip per header; JSON-RPC answers only what it lacks.
    headers: RefCell<BTreeMap<u64, BlockRef>>,
}

/// Headers kept from the mirror: a few `BATCH_BLOCKS` batches.
const CLICKHOUSE_HEADER_CACHE_LIMIT: usize = 50_000;

impl ClickHouseLogSource {
    async fn load_headers(&self, from: u64, to: u64) -> Result<()> {
        let rows = self.clickhouse.block_headers(from, to).await?;
        let mut headers = self.headers.borrow_mut();
        for row in rows {
            let timestamp_ns = i64::try_from(row.timestamp_s)?
                .checked_mul(1_000_000_000)
                .context("block timestamp overflows nanoseconds")?;
            headers.insert(
                row.number,
                BlockRef {
                    number: row.number,
                    hash: row.hash,
                    timestamp_ns,
                },
            );
        }
        while headers.len() > CLICKHOUSE_HEADER_CACHE_LIMIT {
            headers.pop_first();
        }
        Ok(())
    }
}

impl ClickHouseLogSource {
    pub(crate) fn new(clickhouse: crate::clickhouse::ClickHouseClient, rpc: EvmRpcClient) -> Self {
        Self {
            clickhouse,
            blocks: RpcLogSource::new(rpc),
            headers: RefCell::new(BTreeMap::new()),
        }
    }
}

/// The addresses and topic0 list an `eth_getLogs` filter selects, which is all
/// ClickHouse indexes by. A filter may name one address or several, as JSON-RPC
/// allows. A filter it cannot express is an error rather than a silently wider
/// query, and that includes one with no address at all.
///
/// Hex is lowercased to match how the mirror stores it. JSON-RPC treats an
/// address as case-insensitive, so a config written in EIP-55 checksum case
/// works against a node; against ClickHouse it is a string compare that would
/// match nothing and quietly yield a log-free archive.
fn filter_addresses_and_topics(filter: &JsonValue) -> Result<(Vec<String>, Vec<String>)> {
    let addresses = match &filter["address"] {
        JsonValue::String(address) => vec![address.to_ascii_lowercase()],
        JsonValue::Array(addresses) => addresses
            .iter()
            .map(|address| {
                address
                    .as_str()
                    .map(str::to_ascii_lowercase)
                    .context("address must be a string")
            })
            .collect::<Result<Vec<_>>>()?,
        other => bail!("ClickHouse log source needs an address filter, got {other}"),
    };
    if addresses.is_empty() {
        bail!("ClickHouse log source needs at least one address per filter");
    }
    let topics = match &filter["topics"][0] {
        JsonValue::Array(topics) => topics
            .iter()
            .map(|topic| {
                topic
                    .as_str()
                    .map(str::to_ascii_lowercase)
                    .context("topic0 must be a string")
            })
            .collect::<Result<Vec<_>>>()?,
        JsonValue::String(topic) => vec![topic.to_ascii_lowercase()],
        JsonValue::Null => Vec::new(),
        other => bail!("unsupported topic0 filter {other}"),
    };
    Ok((addresses, topics))
}

impl LogSource for ClickHouseLogSource {
    async fn logs(&self, filters: &[JsonValue], from: u64, to: u64) -> Result<Vec<RpcLog>> {
        let mut logs = Vec::new();
        for filter in filters {
            let (addresses, topics) = filter_addresses_and_topics(filter)?;
            let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
            // The mirror is queried one address at a time; a backfill is not
            // latency bound, so one query per market costs nothing that matters.
            for address in &addresses {
                logs.extend(
                    self.clickhouse
                        .logs_by_address(address, &topics, from, to)
                        .await
                        .with_context(|| {
                            format!("failed to fetch ClickHouse logs in blocks {from}..{to}")
                        })?,
                );
            }
        }
        logs.retain(|log| log.removed != Some(true));
        logs.sort_by_key(log_position);
        Ok(logs)
    }

    async fn block(&self, number: u64) -> Result<BlockRef> {
        if let Some(block) = self.headers.borrow().get(&number) {
            return Ok(block.clone());
        }
        self.load_headers(number, number).await?;
        if let Some(block) = self.headers.borrow().get(&number) {
            return Ok(block.clone());
        }
        self.blocks.block(number).await
    }

    async fn prefetch_blocks(&self, from: u64, to: u64) -> Result<()> {
        if to >= from {
            self.load_headers(from, to).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filter_translation_keeps_the_address_and_every_topic0() {
        let filter = json!({
            "address": "0xabc",
            "topics": [["0x11", "0x22"], ["0x33"]],
        });
        let (addresses, topics) = filter_addresses_and_topics(&filter).unwrap();
        assert_eq!(addresses, ["0xabc"]);
        assert_eq!(topics, ["0x11", "0x22"], "only topic0 is indexed");
    }

    /// The mirror stores canonical lowercase hex. A config in EIP-55 checksum
    /// case, which Crystal's is, would otherwise match no rows and leave an
    /// archive with every log missing.
    #[test]
    fn checksum_cased_hex_is_lowercased_to_match_the_mirror() {
        let filter = json!({
            "address": "0x508254c838B2e936B0631440c5C6E3AB3a4a98BD",
            "topics": [["0xAB", "0xCd"], ["0xEF"]],
        });
        let (addresses, topics) = filter_addresses_and_topics(&filter).unwrap();
        assert_eq!(addresses, ["0x508254c838b2e936b0631440c5c6e3ab3a4a98bd"]);
        assert_eq!(topics, ["0xab", "0xcd"]);
    }

    /// Venues fetch every market in one filter; the mirror is then queried
    /// once per address, each lowercased.
    #[test]
    fn a_filter_naming_several_addresses_yields_each_of_them() {
        let filter = json!({"address": ["0xABC", "0xdef"], "topics": [["0x11"]]});
        let (addresses, topics) = filter_addresses_and_topics(&filter).unwrap();
        assert_eq!(addresses, ["0xabc", "0xdef"]);
        assert_eq!(topics, ["0x11"]);
    }

    #[test]
    fn a_filter_clickhouse_cannot_express_is_an_error_not_a_wider_query() {
        // No address, or an empty list, would silently widen into "every
        // address".
        for address in [JsonValue::Null, json!([])] {
            let filter = json!({"address": address, "topics": [["0x11"]]});
            let error = filter_addresses_and_topics(&filter)
                .unwrap_err()
                .to_string();
            assert!(error.contains("address"), "{error}");
        }
    }

    /// A stand-in ClickHouse that answers every query with `rows` (JSONEachRow
    /// lines) and counts the queries it served.
    async fn mirror(
        rows: &'static str,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let served = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = served.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0_u8; 8192];
                let _ = socket.read(&mut buffer).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{rows}",
                    rows.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
                counter.fetch_add(1, Ordering::SeqCst);
            }
        });
        (url, served)
    }

    /// An RPC endpoint nothing listens on: any header read over JSON-RPC fails.
    fn unreachable_rpc() -> EvmRpcClient {
        EvmRpcClient::new("http://127.0.0.1:9".to_owned(), None, 1).unwrap()
    }

    #[tokio::test]
    async fn a_prefetched_range_serves_headers_from_the_mirror_without_rpc() {
        use std::sync::atomic::Ordering;

        let (url, served) = mirror(concat!(
            r#"{"number":10,"hash":"0xa","timestamp_s":100}"#,
            "\n",
            r#"{"number":11,"hash":"0xb","timestamp_s":100}"#,
            "\n",
            r#"{"number":12,"hash":"0xc","timestamp_s":101}"#,
            "\n",
        ))
        .await;
        let source = ClickHouseLogSource::new(
            crate::clickhouse::ClickHouseClient::new(&url, 5).unwrap(),
            unreachable_rpc(),
        );

        source.prefetch_blocks(10, 12).await.unwrap();
        let block = source.block(11).await.unwrap();

        assert_eq!(
            block,
            BlockRef {
                number: 11,
                hash: "0xb".to_owned(),
                timestamp_ns: 100_000_000_000
            }
        );
        assert_eq!(
            source.block(12).await.unwrap().timestamp_ns,
            101_000_000_000
        );
        assert_eq!(
            served.load(Ordering::SeqCst),
            1,
            "one query for the whole range"
        );
    }

    #[tokio::test]
    async fn a_header_outside_the_prefetch_is_read_from_the_mirror() {
        use std::sync::atomic::Ordering;

        let (url, served) = mirror(concat!(
            r#"{"number":42,"hash":"0x2a","timestamp_s":7}"#,
            "\n"
        ))
        .await;
        let source = ClickHouseLogSource::new(
            crate::clickhouse::ClickHouseClient::new(&url, 5).unwrap(),
            unreachable_rpc(),
        );

        let block = source.block(42).await.unwrap();

        assert_eq!(block.hash, "0x2a");
        assert_eq!(block.timestamp_ns, 7_000_000_000);
        assert_eq!(served.load(Ordering::SeqCst), 1);
    }
}
