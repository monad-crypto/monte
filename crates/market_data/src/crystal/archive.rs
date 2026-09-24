use super::{BlockRecord, CrystalConfig};
use crate::evm_rpc::EvmRpcClient;
use anyhow::{Context, Result, ensure};
use apache_avro::{Schema, Writer, types::Value};
use chrono::{Datelike, TimeZone, Utc};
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
    let next = env_u64("START_BLOCK", None)?;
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
    let book_source = env::var("CRYSTAL_BOOK_SOURCE").unwrap_or_else(|_| "events".into());
    ensure!(
        matches!(book_source.as_str(), "events" | "snapshots"),
        "CRYSTAL_BOOK_SOURCE must be events or snapshots"
    );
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
        if book_source == "events" {
            return super::event_history::run(
                &rpc, &url, &config, &root, &schema, next, end, batch,
            )
            .await;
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

    let events = book_source == "events";
    super::rpc_capture::run(
        &rpc,
        &config,
        &root,
        &schema,
        super::rpc_capture::CaptureOptions {
            next,
            end,
            follow,
            confirmations,
            batch,
            events,
            // Unused in snapshots mode, where there is no reconstructed book.
            verify_blocks: if events {
                env_u64("CRYSTAL_BOOK_VERIFY_BLOCKS", Some(1000))?
            } else {
                0
            },
        },
    )
    .await
}

/// Split a batch on UTC day boundaries for standard archive discovery.
pub(crate) fn write_days(root: &Path, schema: &Schema, records: &[BlockRecord]) -> Result<()> {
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
    Ok(())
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
