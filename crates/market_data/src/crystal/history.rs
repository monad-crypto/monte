//! Bulk ClickHouse history with block-hash-pinned RPC book snapshots.
use super::{BlockRecord, CrystalConfig, archive::write_records, decode::trade_topic};
use super::{decode_snapshot, decode_trade, snapshot_call};
use crate::clickhouse::{ClickHouseBlockHeader, ClickHouseClient};
use crate::evm_rpc::{EvmRpcClient, RpcLog, parse_hex_u64};
use anyhow::{Context, Result, ensure};
use apache_avro::Schema;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path};

pub(super) fn validate_headers(
    headers: &[ClickHouseBlockHeader],
    start: u64,
    stop: u64,
) -> Result<()> {
    ensure!(
        headers.len() as u64 == stop - start + 1,
        "incomplete ClickHouse block range {start}..={stop}"
    );
    for (offset, header) in headers.iter().enumerate() {
        ensure!(
            header.number == start + offset as u64,
            "noncontiguous ClickHouse blocks"
        );
        ensure!(
            header.hash.starts_with("0x") && hex::decode(&header.hash[2..])?.len() == 32,
            "invalid ClickHouse block hash"
        );
        if offset > 0 {
            ensure!(
                header.timestamp_s >= headers[offset - 1].timestamp_s,
                "ClickHouse timestamp regression"
            );
        }
    }
    Ok(())
}

pub(super) fn group_logs(
    logs: Vec<RpcLog>,
    headers: &[ClickHouseBlockHeader],
    router: &str,
    topics: &[String],
) -> Result<HashMap<u64, Vec<Value>>> {
    let blocks: HashMap<_, _> = headers.iter().map(|h| (h.number, h)).collect();
    let mut grouped = HashMap::<u64, Vec<Value>>::new();
    let mut identities = std::collections::HashSet::new();
    for log in logs {
        let block = parse_hex_u64(&log.block_number)?;
        let header = blocks
            .get(&block)
            .context("ClickHouse log outside requested range")?;
        ensure!(
            log.block_hash.as_deref() == Some(header.hash.as_str()),
            "ClickHouse log block hash mismatch"
        );
        ensure!(
            log.address
                .as_deref()
                .is_some_and(|a| a.eq_ignore_ascii_case(router)),
            "ClickHouse log router mismatch"
        );
        ensure!(log.removed != Some(true), "removed ClickHouse log");
        ensure!(
            log.topics.first().is_some_and(|t| topics.contains(t)),
            "unexpected ClickHouse log topic"
        );
        let index = parse_hex_u64(&log.log_index)?;
        ensure!(
            identities.insert((block, index)),
            "duplicate ClickHouse log"
        );
        grouped.entry(block).or_default().push(json!({
            "address": log.address, "blockNumber": log.block_number,
            "blockHash": log.block_hash, "transactionHash": log.transaction_hash,
            "transactionIndex": log.transaction_index, "logIndex": log.log_index,
            "data": log.data, "topics": log.topics, "removed": false
        }));
    }
    for logs in grouped.values_mut() {
        logs.sort_by_key(|log| parse_hex_u64(log["logIndex"].as_str().unwrap()).unwrap());
    }
    Ok(grouped)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    rpc: &EvmRpcClient,
    url: &str,
    config: &CrystalConfig,
    root: &Path,
    schema: &Schema,
    mut next: u64,
    end: u64,
    batch: u64,
    concurrency: usize,
) -> Result<()> {
    let history = ClickHouseClient::new(url, 60)?;
    eprintln!("Crystal using ClickHouse block/log history; RPC snapshot concurrency={concurrency}");
    while next <= end {
        let stop = end.min(next.saturating_add(batch - 1));
        let headers = history.block_headers(next, stop).await?;
        validate_headers(&headers, next, stop)?;
        let logs = history
            .logs_by_address(
                &config.router_address.to_ascii_lowercase(),
                &[&trade_topic()],
                next,
                stop,
            )
            .await?;
        let logs = group_logs(logs, &headers, &config.router_address, &[trade_topic()])?;
        let records: Vec<Vec<BlockRecord>> = stream::iter(headers.iter().map(|header| {
            let logs = &logs;
            async move {
                let timestamp = header
                    .timestamp_s
                    .checked_mul(1_000_000_000)
                    .and_then(|t| i64::try_from(t).ok())
                    .context("Crystal timestamp overflow")?;
                let mut records = Vec::with_capacity(config.markets.len());
                for market in &config.markets {
                    let snapshot: String = rpc
                        .rpc(
                            "eth_call",
                            json!([{
                        "to": config.router_address, "data": snapshot_call(market)?
                    }, {"blockHash": header.hash, "requireCanonical": true}]),
                        )
                        .await?;
                    decode_snapshot(market, timestamp as u64, &snapshot)?;
                    let topic = format!("0x{:0>64}", &market.address[2..]);
                    let trades: Vec<_> = logs
                        .get(&header.number)
                        .into_iter()
                        .flatten()
                        .filter(|l| {
                            l["topics"][1]
                                .as_str()
                                .is_some_and(|a| a.eq_ignore_ascii_case(&topic))
                        })
                        .cloned()
                        .collect();
                    for trade in &trades {
                        decode_trade(
                            market,
                            timestamp as u64,
                            trade["data"].as_str().context("trade data missing")?,
                        )?;
                    }
                    records.push(BlockRecord {
                        timestamp_ns: timestamp,
                        block_number: header.number,
                        block_hash: header.hash.clone(),
                        router_address: config.router_address.clone(),
                        market: market.clone(),
                        snapshot,
                        trades,
                    });
                }
                Ok::<_, anyhow::Error>(records)
            }
        }))
        .buffered(concurrency)
        .try_collect()
        .await?;
        // Recheck indexed identities after all canonical RPC calls, before publication.
        let checked = history.block_headers(next, stop).await?;
        ensure!(
            headers == checked,
            "ClickHouse chain changed during Crystal capture"
        );
        for index in 0..config.markets.len() {
            let records: Vec<_> = records.iter().map(|r| r[index].clone()).collect();
            let mut start = 0;
            while start < records.len() {
                let day = records[start]
                    .timestamp_ns
                    .div_euclid(crate::avro_files::DAY_NS);
                let count = records[start..]
                    .iter()
                    .take_while(|r| r.timestamp_ns.div_euclid(crate::avro_files::DAY_NS) == day)
                    .count();
                write_records(root, schema, &records[start..start + count])?;
                start += count;
            }
        }
        eprintln!("Crystal archived blocks {next}..={stop} via ClickHouse");
        next = stop.checked_add(1).context("block number overflow")?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers() -> Vec<ClickHouseBlockHeader> {
        (10..13)
            .map(|number| ClickHouseBlockHeader {
                number,
                hash: format!("0x{number:064x}"),
                timestamp_s: number / 2,
            })
            .collect()
    }

    #[test]
    fn rejects_incomplete_or_inconsistent_headers() {
        let mut h = headers();
        validate_headers(&h, 10, 12).unwrap();
        assert!(validate_headers(&h[..2], 10, 12).is_err());
        h[1].number = 12;
        assert!(validate_headers(&h, 10, 12).is_err());
        h = headers();
        h[1].timestamp_s = 0;
        assert!(validate_headers(&h, 10, 12).is_err());
    }

    fn log(block: u64, index: u64) -> RpcLog {
        serde_json::from_value(json!({
            "address": "0xabc", "topics": [trade_topic()], "data": "0x",
            "blockNumber": format!("0x{block:x}"), "blockHash": format!("0x{block:064x}"),
            "transactionIndex": "0x0", "logIndex": format!("0x{index:x}"), "transactionHash": "0x123"
        })).unwrap()
    }

    #[test]
    fn groups_and_sorts_logs_and_rejects_invalid_identities() {
        let grouped = group_logs(
            vec![log(10, 2), log(10, 1), log(12, 0)],
            &headers(),
            "0xAbC",
            &[trade_topic()],
        )
        .unwrap();
        assert_eq!(grouped[&10][0]["logIndex"], "0x1");
        assert!(!grouped.contains_key(&11));
        assert!(group_logs(vec![log(9, 0)], &headers(), "0xabc", &[trade_topic()]).is_err());
        assert!(
            group_logs(
                vec![log(10, 0), log(10, 0)],
                &headers(),
                "0xabc",
                &[trade_topic()]
            )
            .is_err()
        );
        let mut bad = log(10, 0);
        bad.block_hash = Some("0xwrong".into());
        assert!(group_logs(vec![bad], &headers(), "0xabc", &[trade_topic()]).is_err());
    }
}
