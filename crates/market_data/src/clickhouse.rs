use crate::evm_rpc::{RpcBlockInfo, RpcLog, to_hex_quantity};
use anyhow::{Context, Result, anyhow, bail};
use reqwest::{Client as HttpClient, Url};
use serde::{Deserialize, de::DeserializeOwned};
use std::collections::HashMap;
use tokio::time::{Duration, sleep};

pub struct ClickHouseClient {
    http: HttpClient,
    endpoint: Url,
    username: Option<String>,
    password: Option<String>,
    database: Option<String>,
}

impl ClickHouseClient {
    pub fn new(raw_url: &str, timeout_secs: u64) -> Result<Self> {
        let mut endpoint =
            Url::parse(raw_url).context("failed to parse CLICKHOUSE_URL as a URL")?;
        let username = (!endpoint.username().is_empty()).then(|| endpoint.username().to_string());
        let password = endpoint.password().map(str::to_string);
        let database = endpoint
            .path()
            .trim_matches('/')
            .split('/')
            .next()
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        endpoint
            .set_username("")
            .map_err(|_| anyhow!("failed to clear username from CLICKHOUSE_URL endpoint"))?;
        endpoint
            .set_password(None)
            .map_err(|_| anyhow!("failed to clear password from CLICKHOUSE_URL endpoint"))?;
        endpoint.set_path("/");
        endpoint.set_query(None);
        endpoint.set_fragment(None);

        let http = HttpClient::builder()
            .timeout(Duration::from_secs(timeout_secs))
            .build()
            .context("failed to build ClickHouse HTTP client")?;

        Ok(Self {
            http,
            endpoint,
            username,
            password,
            database,
        })
    }

    pub async fn logs_by_address(
        &self,
        address_hex: &str,
        topic0s: &[&str],
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<RpcLog>> {
        let topic_filter = if topic0s.is_empty() {
            String::new()
        } else {
            let topic_values = topic0s
                .iter()
                .map(|topic| sql_string(topic))
                .collect::<Vec<_>>()
                .join(", ");
            format!("  AND topics_array[1] IN ({topic_values})\n")
        };
        let sql = format!(
            r#"
SELECT
    address,
    topics_array AS topics,
    data,
    block_number,
    transaction_index,
    log_index,
    transaction_hash,
    block_hash,
    toUInt64(toUnixTimestamp(block_timestamp)) AS block_timestamp_s
FROM logs_by_address
WHERE address = {address}
  AND block_number >= {from_block}
  AND block_number <= {to_block}
  AND is_deleted = 0
{topic_filter}ORDER BY block_number, transaction_index, log_index
"#,
            address = sql_string(address_hex),
        );
        self.query::<ClickHouseLogRow>(&sql)
            .await?
            .into_iter()
            .map(ClickHouseLogRow::into_rpc_log)
            .collect()
    }

    pub async fn block_info(&self, block_number: u64) -> Result<RpcBlockInfo> {
        let sql = format!(
            r#"
SELECT toUInt64(toUnixTimestamp(timestamp)) AS timestamp_s
FROM blocks
WHERE number = {block_number}
  AND is_deleted = 0
ORDER BY insert_time DESC
LIMIT 1
"#
        );
        let mut rows = self.query::<ClickHouseBlockRow>(&sql).await?;
        let row = rows
            .pop()
            .with_context(|| format!("ClickHouse missing block {block_number}"))?;
        Ok(RpcBlockInfo {
            timestamp_ns: row.timestamp_s_to_ns()?,
        })
    }

    /// Block timestamps for a whole range in one request. Expiries fall on blocks
    /// that carry no market log of their own, and asking for those one at a time
    /// costs a round trip each, which dominates a multi-month backfill.
    pub async fn block_infos(
        &self,
        from_block: u64,
        to_block: u64,
    ) -> Result<HashMap<u64, RpcBlockInfo>> {
        let sql = format!(
            r#"
SELECT
    number,
    toUInt64(toUnixTimestamp(timestamp)) AS timestamp_s
FROM blocks
WHERE number >= {from_block}
  AND number <= {to_block}
  AND is_deleted = 0
ORDER BY number, insert_time DESC
LIMIT 1 BY number
"#
        );
        self.query::<ClickHouseNumberedBlockRow>(&sql)
            .await?
            .into_iter()
            .map(|row| {
                Ok((
                    row.number,
                    RpcBlockInfo {
                        timestamp_ns: row.block.timestamp_s_to_ns()?,
                    },
                ))
            })
            .collect()
    }

    /// Canonical identities and timestamps for block-pinned historical recording.
    pub async fn block_headers(
        &self,
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<ClickHouseBlockHeader>> {
        self.query(&format!(
            r#"
SELECT number, hash, toUInt64(toUnixTimestamp(timestamp)) AS timestamp_s
FROM blocks
WHERE number >= {from_block} AND number <= {to_block} AND is_deleted = 0
ORDER BY number, insert_time DESC
LIMIT 1 BY number
"#
        ))
        .await
    }

    async fn query<T: DeserializeOwned>(&self, sql: &str) -> Result<Vec<T>> {
        let mut request = self
            .http
            .post(self.endpoint.clone())
            .body(format!("{sql}\nFORMAT JSONEachRow\n"))
            // ClickHouse ignores `Accept-Encoding` without this, and a
            // backfill's log rows are JSON that gzip shrinks several times.
            .query(&[("enable_http_compression", "1")]);
        if let Some(database) = &self.database {
            request = request.query(&[("database", database.as_str())]);
        }
        if let Some(username) = &self.username {
            request = request.basic_auth(username, self.password.as_deref());
        }

        for attempt in 0..6 {
            let response = match request
                .try_clone()
                .context("failed to clone ClickHouse query")?
                .send()
                .await
            {
                Ok(response) => response,
                Err(error) if attempt < 5 => {
                    sleep(Duration::from_millis(250 * (attempt + 1))).await;
                    eprintln!("retrying ClickHouse query after send error: {error}");
                    continue;
                }
                Err(error) => return Err(error).context("failed to send ClickHouse query"),
            };
            let status = response.status();
            let body = match response.text().await {
                Ok(body) => body,
                Err(error) if attempt < 5 => {
                    sleep(Duration::from_millis(250 * (attempt + 1))).await;
                    eprintln!("retrying ClickHouse query after read error: {error}");
                    continue;
                }
                Err(error) => return Err(error).context("failed to read ClickHouse response body"),
            };
            if !status.is_success() {
                bail!("ClickHouse query failed with HTTP {status}: {body}");
            }

            return body
                .lines()
                .filter(|line| !line.trim().is_empty())
                .map(|line| {
                    serde_json::from_str(line)
                        .with_context(|| format!("failed to decode ClickHouse JSONEachRow: {line}"))
                })
                .collect();
        }

        unreachable!("ClickHouse query retry loop should return or error")
    }
}

#[derive(Deserialize)]
struct ClickHouseLogRow {
    address: String,
    topics: Vec<String>,
    data: String,
    block_number: u64,
    transaction_index: u64,
    log_index: u64,
    transaction_hash: String,
    block_hash: String,
    block_timestamp_s: u64,
}

impl ClickHouseLogRow {
    fn into_rpc_log(self) -> Result<RpcLog> {
        Ok(RpcLog {
            address: Some(self.address),
            topics: self.topics,
            data: self.data,
            block_number: to_hex_quantity(self.block_number),
            transaction_index: to_hex_quantity(self.transaction_index),
            log_index: to_hex_quantity(self.log_index),
            transaction_hash: self.transaction_hash,
            block_hash: Some(self.block_hash),
            block_timestamp: Some(to_hex_quantity(self.block_timestamp_s)),
            removed: Some(false),
            received_timestamp_ns: None,
        })
    }
}

#[derive(Deserialize)]
struct ClickHouseBlockRow {
    timestamp_s: u64,
}

#[derive(Deserialize)]
struct ClickHouseNumberedBlockRow {
    number: u64,
    #[serde(flatten)]
    block: ClickHouseBlockRow,
}

impl ClickHouseBlockRow {
    fn timestamp_s_to_ns(&self) -> Result<i64> {
        self.timestamp_s
            .checked_mul(1_000_000_000)
            .and_then(|value| i64::try_from(value).ok())
            .ok_or_else(|| anyhow!("timestamp seconds overflow: {}", self.timestamp_s))
    }
}

fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct ClickHouseBlockHeader {
    pub number: u64,
    pub hash: String,
    pub timestamp_s: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// A stand-in ClickHouse that, like the real one, compresses only when
    /// the query enables it and the client accepts gzip.
    #[tokio::test]
    async fn queries_ask_clickhouse_to_compress_and_decode_the_reply() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 4096];
            while !String::from_utf8_lossy(&request).contains("\r\n\r\n") {
                let read = socket.read(&mut buffer).await.unwrap();
                request.extend_from_slice(&buffer[..read]);
            }
            let head = String::from_utf8_lossy(&request).to_ascii_lowercase();
            let compress = head.contains("enable_http_compression=1")
                && head.contains("accept-encoding: gzip");
            let rows = b"{\"number\":42,\"hash\":\"0x2a\",\"timestamp_s\":7}\n";
            let mut reply = Vec::new();
            match compress {
                true => {
                    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
                    encoder.write_all(rows).unwrap();
                    let gzipped = encoder.finish().unwrap();
                    reply.extend(
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\n\
                             Content-Length: {}\r\nConnection: close\r\n\r\n",
                            gzipped.len()
                        )
                        .bytes(),
                    );
                    reply.extend(gzipped);
                }
                false => reply.extend(
                    b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                ),
            }
            socket.write_all(&reply).await.unwrap();
            let _ = socket.shutdown().await;
        });
        let client = ClickHouseClient::new(&url, 5).unwrap();

        let headers = client.block_headers(42, 42).await.unwrap();

        assert_eq!(headers.len(), 1);
        assert_eq!(headers[0].hash, "0x2a");
    }
}
