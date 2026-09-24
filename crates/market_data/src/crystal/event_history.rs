//! Historical book reconstruction from a complete seed and indexed events.
use super::event_book::{fill_topic, orders_topic};
use super::history::{group_logs, validate_headers};
use super::{BlockRecord, CrystalConfig, archive::write_records, decode::trade_topic};
use super::{decode_snapshot, decode_trade, event_seed};
use crate::clickhouse::ClickHouseClient;
use crate::evm_rpc::{EvmRpcClient, to_hex_quantity};
use anyhow::{Context, Result, ensure};
use apache_avro::Schema;
use serde_json::{Value, json};
use std::path::Path;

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
) -> Result<()> {
    let history = ClickHouseClient::new(url, 60)?;
    let seed_block = next
        .checked_sub(1)
        .context("Crystal event replay requires START_BLOCK > 0")?;
    let header: Value = rpc
        .rpc(
            "eth_getBlockByNumber",
            json!([to_hex_quantity(seed_block), false]),
        )
        .await?;
    let seed_hash = header["hash"].as_str().context("seed block missing hash")?;
    let mut books = Vec::new();
    for market in &config.markets {
        books.push(event_seed::seed(rpc, config, market, seed_hash).await?);
    }
    eprintln!(
        "Crystal using ClickHouse event reconstruction; full book seeded at {seed_block}; RPC verification at every batch boundary"
    );
    let topics = vec![trade_topic(), orders_topic(), fill_topic()];
    let topic_refs: Vec<_> = topics.iter().map(String::as_str).collect();
    while next <= end {
        let stop = end.min(next.saturating_add(batch - 1));
        let headers = history.block_headers(next, stop).await?;
        validate_headers(&headers, next, stop)?;
        let logs = history
            .logs_by_address(
                &config.router_address.to_ascii_lowercase(),
                &topic_refs,
                next,
                stop,
            )
            .await?;
        let logs = group_logs(logs, &headers, &config.router_address, &topics)?;
        let mut records = vec![Vec::new(); config.markets.len()];
        for header in &headers {
            let timestamp = header
                .timestamp_s
                .checked_mul(1_000_000_000)
                .and_then(|n| i64::try_from(n).ok())
                .context("Crystal timestamp overflow")?;
            for (index, market) in config.markets.iter().enumerate() {
                let topic = format!("0x{:0>64}", &market.address[2..]);
                let events: Vec<_> = logs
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
                books[index].apply_block(&events).with_context(|| {
                    format!("Crystal {} block {}", market.symbol, header.number)
                })?;
                let snapshot = books[index].snapshot(market)?;
                decode_snapshot(market, timestamp as u64, &snapshot)?;
                let trades: Vec<_> = events
                    .into_iter()
                    .filter(|l| l["topics"][0] == topics[0])
                    .collect();
                for trade in &trades {
                    decode_trade(
                        market,
                        timestamp as u64,
                        trade["data"].as_str().context("trade data missing")?,
                    )?;
                }
                records[index].push(BlockRecord {
                    timestamp_ns: timestamp,
                    block_number: header.number,
                    block_hash: header.hash.clone(),
                    router_address: config.router_address.clone(),
                    market: market.clone(),
                    snapshot,
                    trades,
                });
            }
        }
        // Check reconstructed state against the contract before publishing any market.
        // This also ensures the indexed boundary hash is canonical on the RPC node.
        for (index, market) in config.markets.iter().enumerate() {
            let last = records[index].last().context("empty event batch")?;
            let expected = event_seed::snapshot(rpc, config, market, &last.block_hash).await?;
            ensure!(
                last.snapshot == expected,
                "Crystal {} reconstructed book differs from RPC at block {stop}; batch not published",
                market.symbol
            );
        }
        ensure!(
            headers == history.block_headers(next, stop).await?,
            "ClickHouse chain changed during Crystal event capture"
        );
        for market_records in records {
            let mut start = 0;
            while start < market_records.len() {
                let day = market_records[start]
                    .timestamp_ns
                    .div_euclid(crate::avro_files::DAY_NS);
                let count = market_records[start..]
                    .iter()
                    .take_while(|r| r.timestamp_ns.div_euclid(crate::avro_files::DAY_NS) == day)
                    .count();
                write_records(root, schema, &market_records[start..start + count])?;
                start += count;
            }
        }
        eprintln!(
            "Crystal archived blocks {next}..={stop} via ClickHouse events (RPC book verified)"
        );
        next = stop.checked_add(1).context("block number overflow")?;
    }
    Ok(())
}
