use super::decode::trade_topic;
use super::{BlockRecord, CrystalConfig, decode_snapshot, decode_trade, snapshot_call};
use crate::evm_rpc::{EvmRpcClient, hex_seconds_to_ns, parse_hex_u64, to_hex_quantity};
use anyhow::{Context, Result, ensure};
use apache_avro::{Schema, Writer, types::Value};
use chrono::{Datelike, TimeZone, Utc};
use serde_json::json;
use std::{
    env,
    fs::{self, OpenOptions},
    io::BufWriter,
    path::{Path, PathBuf},
};

pub(crate) const SCHEMA: &str = include_str!("../../schemas/crystal_block.avsc");

fn env_u64(name: &str, default: Option<u64>) -> Result<u64> {
    match env::var(name) {
        Ok(value) => value.parse().with_context(|| format!("invalid {name}")),
        Err(_) => default.with_context(|| format!("{name} is required")),
    }
}

/// Read-only, block-pinned capture. Each published file is a complete batch.
pub async fn run_from_env() -> Result<()> {
    dotenvy::dotenv().ok();
    let config = CrystalConfig::load(Path::new(
        &env::var("CRYSTAL_MARKET_DATA_CONFIG")
            .context("CRYSTAL_MARKET_DATA_CONFIG is required")?,
    ))?;
    let rpc = EvmRpcClient::new(
        env::var("CRYSTAL_RPC_HTTP_URL").context("CRYSTAL_RPC_HTTP_URL is required")?,
        None,
        30,
    )?;
    let root = PathBuf::from(env::var("MARKET_DATA_ROOT").context("MARKET_DATA_ROOT is required")?);
    let mut next = env_u64("START_BLOCK", None)?;
    let end = env::var("END_BLOCK")
        .ok()
        .map(|v| v.parse::<u64>())
        .transpose()?;
    let follow = match env::var("FOLLOW").as_deref().unwrap_or("false") {
        "true" => true,
        "false" => false,
        _ => anyhow::bail!("FOLLOW must be true or false"),
    };
    ensure!(follow || end.is_some(), "set END_BLOCK or FOLLOW=true");
    ensure!(
        end.is_none_or(|end| end >= next),
        "END_BLOCK precedes START_BLOCK"
    );
    let confirmations = env_u64("CONFIRMATIONS", Some(10))?;
    let batch = env_u64("BATCH_BLOCKS", Some(100))?;
    ensure!(
        (1..=10_000).contains(&batch),
        "BATCH_BLOCKS must be 1..10000"
    );
    let schema = Schema::parse_str(SCHEMA)?;
    if let (Some(end), false, Ok(url)) = (end, follow, env::var("CLICKHOUSE_URL")) {
        let concurrency = env_u64("CRYSTAL_SNAPSHOT_CONCURRENCY", Some(16))?;
        ensure!(
            (1..=128).contains(&concurrency),
            "CRYSTAL_SNAPSHOT_CONCURRENCY must be 1..128"
        );
        let head = rpc.block_number().await?;
        ensure!(
            head.checked_sub(confirmations)
                .is_some_and(|head| end <= head),
            "requested blocks are not confirmed yet"
        );
        match env::var("CRYSTAL_BOOK_SOURCE")
            .as_deref()
            .unwrap_or("events")
        {
            "events" => {
                return super::event_history::run(
                    &rpc, &url, &config, &root, &schema, next, end, batch,
                )
                .await;
            }
            "snapshots" => {}
            _ => anyhow::bail!("CRYSTAL_BOOK_SOURCE must be events or snapshots"),
        }
        return super::history::run(
            &rpc,
            &url,
            &config,
            &root,
            &schema,
            next,
            end,
            batch,
            concurrency as usize,
        )
        .await;
    }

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
            let mut logs: Vec<serde_json::Value> = rpc.rpc("eth_getLogs", json!([{
                "address": config.router_address, "blockHash": hash, "topics": [trade_topic()]
            }])).await?;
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
                parse_hex_u64(log["logIndex"].as_str().context("log has no index")?)?;
            }
            logs.sort_by_key(|log| parse_hex_u64(log["logIndex"].as_str().unwrap()).unwrap());
            for (index, market) in config.markets.iter().enumerate() {
                let snapshot: String = rpc
                    .rpc(
                        "eth_call",
                        json!([{
                    "to": config.router_address, "data": snapshot_call(market)?
                }, {"blockHash": hash, "requireCanonical": true}]),
                    )
                    .await?;
                decode_snapshot(market, u64::try_from(timestamp)?, &snapshot)?;
                let market_topic = format!("0x{:0>64}", &market.address[2..]);
                let trades: Vec<_> = logs
                    .iter()
                    .filter(|log| {
                        log["topics"][1]
                            .as_str()
                            .is_some_and(|address| address.eq_ignore_ascii_case(&market_topic))
                    })
                    .cloned()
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

pub(crate) fn write_records(root: &Path, schema: &Schema, records: &[BlockRecord]) -> Result<()> {
    let first = records.first().context("empty Crystal batch")?;
    let last = records.last().unwrap();
    let date = Utc.timestamp_nanos(first.timestamp_ns);
    let dir = root
        .join("crystal")
        .join(&first.market.symbol)
        .join(format!(
            "{:04}/{:02}/{:02}",
            date.year(),
            date.month(),
            date.day()
        ));
    fs::create_dir_all(&dir)?;
    let path = dir.join(format!("{}_{}.avro", first.timestamp_ns, last.timestamp_ns));
    let temporary = dir.join(format!(
        ".{}-{}.partial",
        first.block_number, last.block_number
    ));
    ensure!(
        !path.exists(),
        "Crystal output already exists: {}",
        path.display()
    );
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)?;
    let mut writer = Writer::new(schema, BufWriter::new(file));
    for record in records {
        writer.append(Value::Record(vec![
            ("timestamp_ns".into(), Value::Long(record.timestamp_ns)),
            (
                "payload".into(),
                Value::String(serde_json::to_string(record)?),
            ),
        ]))?;
    }
    let mut output = writer.into_inner()?;
    std::io::Write::flush(&mut output)?;
    output.get_ref().sync_all()?;
    // Hard-link publication never overwrites an existing archive.
    fs::hard_link(&temporary, &path)?;
    fs::remove_file(temporary)?;
    Ok(())
}
