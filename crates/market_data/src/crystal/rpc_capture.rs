//! Confirmed RPC capture with one full-depth seed and incremental book events.
use super::archive::write_records;
use super::decode::trade_topic;
use super::event_book::{fill_topic, orders_topic};
use super::{BlockRecord, CrystalConfig, decode_snapshot, decode_trade, event_seed, snapshot_call};
use crate::evm_rpc::{EvmRpcClient, hex_seconds_to_ns, parse_hex_u64, to_hex_quantity};
use anyhow::{Context, Result, ensure};
use apache_avro::Schema;
use serde_json::json;
use std::path::Path;

pub(super) struct CaptureOptions {
    pub next: u64,
    pub end: Option<u64>,
    pub follow: bool,
    pub confirmations: u64,
    pub batch: u64,
    pub events: bool,
    pub verify_blocks: u64,
}

pub(super) async fn run(
    rpc: &EvmRpcClient,
    config: &CrystalConfig,
    root: &Path,
    schema: &Schema,
    options: CaptureOptions,
) -> Result<()> {
    let CaptureOptions {
        mut next,
        end,
        follow,
        confirmations,
        batch,
        events,
        verify_blocks,
    } = options;
    ensure!(
        !events || (next > 0 && verify_blocks > 0),
        "event capture requires START_BLOCK > 0 and CRYSTAL_BOOK_VERIFY_BLOCKS > 0"
    );
    let topics = if events {
        vec![trade_topic(), orders_topic(), fill_topic()]
    } else {
        vec![trade_topic()]
    };
    let mut books = None;
    let mut previous: Option<(String, i64)> = None;
    let mut unverified = 0_u64;
    loop {
        if end.is_some_and(|end| next > end) {
            return Ok(());
        }
        let head = rpc.block_number().await?;
        let available = head.checked_sub(confirmations);
        if available.is_none_or(|head| head < next) {
            ensure!(follow, "requested blocks are not confirmed yet");
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            continue;
        }
        // Wait for the first requested block to be confirmed before taking the seed.
        if events && books.is_none() {
            let seed_block = next - 1;
            let header: serde_json::Value = rpc
                .rpc(
                    "eth_getBlockByNumber",
                    json!([to_hex_quantity(seed_block), false]),
                )
                .await?;
            let hash = header["hash"].as_str().context("seed block has no hash")?;
            let time = hex_seconds_to_ns(
                header["timestamp"]
                    .as_str()
                    .context("seed block has no timestamp")?,
            )?;
            let mut seeded = Vec::new();
            for market in &config.markets {
                seeded.push(event_seed::seed(rpc, config, market, hash).await?);
            }
            books = Some(seeded);
            previous = Some((hash.to_owned(), time));
            eprintln!(
                "Crystal RPC event capture seeded full book at {seed_block}; verification interval={verify_blocks} blocks"
            );
        }
        let stop = available
            .unwrap()
            .min(end.unwrap_or(u64::MAX))
            .min(next.saturating_add(batch - 1));
        let mut records = vec![Vec::new(); config.markets.len()];
        for block in next..=stop {
            let tag = to_hex_quantity(block);
            let header: serde_json::Value =
                rpc.rpc("eth_getBlockByNumber", json!([tag, false])).await?;
            let hash = header["hash"].as_str().context("block has no hash")?;
            let timestamp = hex_seconds_to_ns(
                header["timestamp"]
                    .as_str()
                    .context("block has no timestamp")?,
            )?;
            if let Some((parent, time)) = &previous {
                ensure!(
                    header["parentHash"].as_str() == Some(parent.as_str()),
                    "Crystal chain changed between blocks; restart from a verified archive boundary"
                );
                ensure!(timestamp >= *time, "Crystal block timestamp regressed");
            }
            let mut logs: Vec<serde_json::Value> = rpc
                .rpc(
                    "eth_getLogs",
                    json!([{
                        "address": config.router_address, "blockHash": hash, "topics": [topics]
                    }]),
                )
                .await?;
            let mut indices = std::collections::HashSet::new();
            for log in &logs {
                ensure!(
                    log["removed"].as_bool() != Some(true),
                    "removed Crystal log"
                );
                ensure!(
                    log["blockHash"].as_str() == Some(hash),
                    "Crystal log block hash mismatch"
                );
                ensure!(
                    log["address"]
                        .as_str()
                        .is_some_and(|a| a.eq_ignore_ascii_case(&config.router_address)),
                    "Crystal log router mismatch"
                );
                ensure!(
                    parse_hex_u64(
                        log["blockNumber"]
                            .as_str()
                            .context("log has no block number")?
                    )? == block,
                    "Crystal log block number mismatch"
                );
                ensure!(
                    log["topics"].as_array().is_some_and(|t| t.len() == 3)
                        && log["topics"][0]
                            .as_str()
                            .is_some_and(|t| topics.iter().any(|wanted| wanted == t)),
                    "unexpected Crystal log topics"
                );
                let log_index =
                    parse_hex_u64(log["logIndex"].as_str().context("log has no index")?)?;
                ensure!(indices.insert(log_index), "duplicate Crystal log index");
            }
            logs.sort_by_key(|log| parse_hex_u64(log["logIndex"].as_str().unwrap()).unwrap());
            for (index, market) in config.markets.iter().enumerate() {
                let market_topic = format!("0x{:0>64}", &market.address[2..]);
                let market_logs: Vec<_> = logs
                    .iter()
                    .filter(|log| {
                        log["topics"][1]
                            .as_str()
                            .is_some_and(|address| address.eq_ignore_ascii_case(&market_topic))
                    })
                    .cloned()
                    .collect();
                let snapshot = if let Some(books) = &mut books {
                    books[index]
                        .apply_block(&market_logs)
                        .with_context(|| format!("Crystal {} block {block}", market.symbol))?;
                    books[index].snapshot(market)?
                } else {
                    rpc.rpc(
                        "eth_call",
                        json!([{
                        "to": config.router_address, "data": snapshot_call(market)?
                    }, {"blockHash": hash, "requireCanonical": true}]),
                    )
                    .await?
                };
                decode_snapshot(market, u64::try_from(timestamp)?, &snapshot)?;
                let trades: Vec<_> = market_logs
                    .into_iter()
                    .filter(|l| l["topics"][0] == trade_topic())
                    .collect();
                for trade in &trades {
                    decode_trade(
                        market,
                        u64::try_from(timestamp)?,
                        trade["data"].as_str().context("trade data missing")?,
                    )?;
                }
                records[index].push(BlockRecord {
                    timestamp_ns: timestamp,
                    block_number: block,
                    block_hash: hash.to_owned(),
                    router_address: config.router_address.clone(),
                    market: market.clone(),
                    snapshot,
                    trades,
                });
            }
            previous = Some((hash.to_owned(), timestamp));
        }
        unverified = unverified.saturating_add(stop - next + 1);
        if events && (unverified >= verify_blocks || end == Some(stop)) {
            for (index, market) in config.markets.iter().enumerate() {
                let last = records[index].last().context("empty Crystal batch")?;
                let expected = event_seed::snapshot(rpc, config, market, &last.block_hash).await?;
                ensure!(
                    last.snapshot == expected,
                    "Crystal {} reconstructed book differs from RPC at block {stop}; batch not published",
                    market.symbol
                );
            }
            unverified = 0;
        }
        // Recheck canonical identity before publishing the batch.
        for record in &records[0] {
            let header: serde_json::Value = rpc
                .rpc(
                    "eth_getBlockByNumber",
                    json!([to_hex_quantity(record.block_number), false]),
                )
                .await?;
            ensure!(
                header["hash"].as_str() == Some(&record.block_hash),
                "chain changed during Crystal capture; retry batch"
            );
        }
        for market_records in records {
            // Split on UTC day boundaries for standard archive discovery.
            let mut start = 0;
            while start < market_records.len() {
                let day = market_records[start]
                    .timestamp_ns
                    .div_euclid(crate::avro_files::DAY_NS);
                let count = market_records[start..]
                    .iter()
                    .take_while(|r| r.timestamp_ns.div_euclid(crate::avro_files::DAY_NS) == day)
                    .count();
                write_records(&root, &schema, &market_records[start..start + count])?;
                start += count;
            }
        }
        eprintln!("Crystal archived blocks {next}..={stop}");
        next = stop.checked_add(1).context("block number overflow")?;
    }
}

#[cfg(test)]
#[path = "rpc_capture_tests.rs"]
mod tests;
