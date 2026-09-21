use crate::avro_files::{
    finalize_avro_file, find_avro_file_by_start, live_segment_end_for, live_segment_start_for,
};
use crate::clickhouse::ClickHouseClient;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::diagnostics::{DiagnosticSummary, SummarizedDiagnostics, spool_diagnostic_summary};
use crate::evm_rpc::{
    EvmRpcClient, RpcBlockInfo as BlockInfo, RpcLog, hex_seconds_to_ns, parse_hex_u64,
    parse_new_head_message, to_hex_quantity,
};
use crate::live_publish::{
    BestEffortNatsPublisher, LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate,
    new_publisher_session_id,
};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Codec, Decimal, Schema, Writer, types::Value};
use chrono::{Datelike, TimeZone, Utc};
use dotenvy::dotenv;
use futures_util::StreamExt;
use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{ToPrimitive, Zero};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    env,
    fs::{self, File, OpenOptions},
    io::BufWriter,
    path::{Path, PathBuf},
};
use tokio::time::{self, Duration};

mod app;
mod avro;
mod checkpoint;
mod config;
mod decode;
mod diagnostics;
mod history;
mod market;
mod persistence;
mod prepare;
mod rpc;
mod snapshot;
mod types;
mod writer;

use self::{
    app::*, avro::*, checkpoint::*, config::*, decode::*, market::*, prepare::*, rpc::*, types::*,
    writer::*,
};

const DRAKE_DATA_DIR_NAME: &str = "drake";
const DEFAULT_TRADING_ADDRESS: &str = "0xE6dfD064F1CFf4F62236fC862A2543EA98380F32";
const DEFAULT_COMMON_HELPER_ADDRESS: &str = "0x4939AEf78CD2Dc2bAE5bf9DA51C61A113Cae909a";
const DEFAULT_PLATFORM_MANAGER_ADDRESS: &str = "0x7940575377C3c2ABdA23813c123b4C880E217d6d";
const MINUTE_NS: i64 = 60 * 1_000_000_000;
const THREE_HOURS_NS: i64 = 3 * 60 * 60 * 1_000_000_000;
const DIAGNOSTIC_FLUSH_INTERVAL_SECS: u64 = 60;
pub(crate) const TERMINAL_ORDER_STATE: u64 = 3;

const INSTRUMENT_SELECTOR: &str = "0xc05ac17c";
const GET_ORDER_BOOK_BY_INST_ID_SELECTOR: &str = "0xde4a872c";
const GET_TOP_N_BUY_ORDERS_SELECTOR: &str = "0x034f9c38";
const GET_TOP_N_SELL_ORDERS_SELECTOR: &str = "0x0d9c0d95";

const LIMIT_ORDER_CREATED_TOPIC0: &str =
    "0xeaf5470433a5179c06bf6ad36a2c85fe298226723b1541d01efbf4812ddbba7b";
const LIMIT_ORDER_MODIFIED_TOPIC0: &str =
    "0x4faf905c59d1d8f751a461274695b2985d465bc0ab5818e8c53e12c6973085c1";
const ORDER_CANCELLED_TOPIC0: &str =
    "0x61b9399f2f0f32ca39ce8d7be32caed5ec22fe07a6daba3a467ed479ec606582";
const TAKER_ORDER_EXECUTED_TOPIC0: &str =
    "0x735ae3eb66d9bb46f8e646418063d025e1eda940157e8b381295317168ea5921";
const TRIGGER_ORDER_CREATED_TOPIC0: &str =
    "0xdc9f2c73d6de74823d1c82330aeb583826c921b540962d446c67df9b23ae96e6";
const MAKER_ORDER_MATCHED_TOPIC0: &str =
    "0xac00b2d1936743fb0963bb175b6d8eb668d279df563a726672254db16df3ea7b";
const ORDER_REJECTED_AND_REMOVED_TOPIC0: &str =
    "0x690526f6bf6a24cdbf773084e8c21fd1d12cdd445d384cbfdc367d10548851d6";
const ORDER_STATE_CHANGED_TOPIC0: &str =
    "0xd19c095b6663262c0d185cb9af2f6b124da71e0ade064635e320fda8c705a1bc";
const ORDER_SKIPPED_TOPIC0: &str =
    "0xfa4f7e065238021886cad799520c3d3b3397614d834dcf35ac5ff5c21020dda7";

const DRAKE_TRADING_TOPIC0S: &[&str] = &[
    LIMIT_ORDER_CREATED_TOPIC0,
    LIMIT_ORDER_MODIFIED_TOPIC0,
    ORDER_CANCELLED_TOPIC0,
    TAKER_ORDER_EXECUTED_TOPIC0,
    TRIGGER_ORDER_CREATED_TOPIC0,
];
const DRAKE_ORDER_BOOK_TOPIC0S: &[&str] = &[
    MAKER_ORDER_MATCHED_TOPIC0,
    ORDER_REJECTED_AND_REMOVED_TOPIC0,
    ORDER_STATE_CHANGED_TOPIC0,
    ORDER_SKIPPED_TOPIC0,
];

type Address20 = [u8; 20];
type Hash32 = [u8; 32];

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let event_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/drake_order_event.avsc"))
            .context("failed to parse Drake order event schema")?,
    ));
    let snapshot_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/drake_orderbook_snapshot.avsc"))
            .context("failed to parse Drake snapshot schema")?,
    ));
    let config = Config::from_env()?;
    let mut app = App::new(config, event_schema, snapshot_schema).await?;
    app.run().await
}

fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}

fn parse_segment_duration_env() -> Result<Option<Duration>> {
    env::var("SEGMENT_SECONDS")
        .or_else(|_| env::var("SEGMENT_INTERVAL_SECONDS"))
        .ok()
        .map(|value| {
            let secs: u64 = value.parse().context("invalid SEGMENT_SECONDS")?;
            if secs == 0 {
                bail!("SEGMENT_SECONDS must be greater than zero");
            }
            Ok::<Duration, anyhow::Error>(Duration::from_secs(secs))
        })
        .transpose()
}

fn resolve_data_path(data_dir: &Path, path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        data_dir.join(path)
    }
}

fn default_checkpoint_path(data_dir: &Path) -> PathBuf {
    data_dir
        .join("checkpoints")
        .join("drake-market-data.checkpoint.json")
}

fn should_write_timestamp(
    timestamp_ns: i64,
    write_start_ns: Option<i64>,
    write_end_ns: Option<i64>,
) -> bool {
    if let Some(write_start_ns) = write_start_ns {
        if timestamp_ns < write_start_ns {
            return false;
        }
    }
    if let Some(write_end_ns) = write_end_ns {
        if timestamp_ns >= write_end_ns {
            return false;
        }
    }
    true
}

fn floor_to_minute(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(MINUTE_NS) * MINUTE_NS
}

fn floor_to_window_start(timestamp_ns: i64) -> i64 {
    timestamp_ns.div_euclid(THREE_HOURS_NS) * THREE_HOURS_NS
}

fn market_window_dir(base_dir: &Path, market_id: u64, timestamp_ns: i64) -> PathBuf {
    let dt = Utc.timestamp_nanos(timestamp_ns);
    base_dir
        .join(market_id.to_string())
        .join(format!("{:04}", dt.year()))
        .join(format!("{:02}", dt.month()))
        .join(format!("{:02}", dt.day()))
}

fn parse_address(value: &str) -> Result<Address20> {
    parse_hex_bytes::<20>(value)
}

fn parse_hash32(value: &str) -> Result<Hash32> {
    parse_hex_bytes::<32>(value)
}

fn parse_hex_bytes<const N: usize>(value: &str) -> Result<[u8; N]> {
    let bytes = hex::decode(value.trim_start_matches("0x"))
        .with_context(|| format!("invalid hex {value}"))?;
    if bytes.len() != N {
        bail!("expected {N} bytes, got {} for {value}", bytes.len());
    }
    let mut out = [0u8; N];
    out.copy_from_slice(&bytes);
    Ok(out)
}

fn parse_decimal_biguint(value: &str) -> Result<BigUint> {
    BigUint::parse_bytes(value.as_bytes(), 10)
        .ok_or_else(|| anyhow!("invalid decimal BigUint {value}"))
}

fn address_hex(address: &Address20) -> String {
    format!("0x{}", hex::encode(address))
}

fn hash_hex(hash: &Hash32) -> String {
    format!("0x{}", hex::encode(hash))
}

fn abi_words(data: &str) -> Result<Vec<Vec<u8>>> {
    let bytes = hex::decode(data.trim_start_matches("0x"))
        .with_context(|| format!("invalid ABI hex {data}"))?;
    if bytes.len() % 32 != 0 {
        bail!("ABI payload length {} is not a multiple of 32", bytes.len());
    }
    Ok(bytes.chunks(32).map(|chunk| chunk.to_vec()).collect())
}

fn ensure_words(words: &[Vec<u8>], expected: usize, label: &str) -> Result<()> {
    if words.len() < expected {
        bail!(
            "{label} expected at least {expected} ABI words, got {}",
            words.len()
        );
    }
    Ok(())
}

fn word_to_biguint(word: &[u8]) -> Result<BigUint> {
    if word.len() != 32 {
        bail!("expected 32-byte ABI word, got {}", word.len());
    }
    Ok(BigUint::from_bytes_be(word))
}

fn word_to_u64(word: &[u8]) -> Result<u64> {
    word_to_biguint(word)?
        .to_u64()
        .ok_or_else(|| anyhow!("ABI uint does not fit in u64"))
}

fn word_to_u32(word: &[u8]) -> Result<u32> {
    word_to_biguint(word)?
        .to_u32()
        .ok_or_else(|| anyhow!("ABI uint does not fit in u32"))
}

fn word_to_usize(word: &[u8]) -> Result<usize> {
    word_to_biguint(word)?
        .to_usize()
        .ok_or_else(|| anyhow!("ABI uint does not fit in usize"))
}

fn word_to_bool(word: &[u8]) -> Result<bool> {
    match word_to_u64(word)? {
        0 => Ok(false),
        1 => Ok(true),
        other => bail!("invalid ABI bool value {other}"),
    }
}

fn word_to_address(word: &[u8]) -> Result<Address20> {
    if word.len() != 32 {
        bail!("expected 32-byte ABI word, got {}", word.len());
    }
    let mut address = [0u8; 20];
    address.copy_from_slice(&word[12..32]);
    Ok(address)
}

fn topic_word(topics: &[String], index: usize, label: &str) -> Result<Vec<u8>> {
    let topic = topics
        .get(index)
        .ok_or_else(|| anyhow!("{label} missing topic {index}"))?;
    let bytes = hex::decode(topic.trim_start_matches("0x"))
        .with_context(|| format!("invalid topic {topic}"))?;
    if bytes.len() != 32 {
        bail!(
            "{label} topic {index} expected 32 bytes, got {}",
            bytes.len()
        );
    }
    Ok(bytes)
}

fn topic_to_u64(topics: &[String], index: usize, label: &str) -> Result<u64> {
    word_to_u64(&topic_word(topics, index, label)?)
}

fn topic_to_address(topics: &[String], index: usize, label: &str) -> Result<Address20> {
    word_to_address(&topic_word(topics, index, label)?)
}

fn decode_dynamic_bytes(words: &[Vec<u8>], field_index: usize, label: &str) -> Result<Vec<u8>> {
    ensure_words(words, field_index + 1, label)?;
    let offset = word_to_usize(&words[field_index])?;
    if offset % 32 != 0 {
        bail!("{label} dynamic bytes offset {offset} is not word-aligned");
    }
    let len_index = offset / 32;
    ensure_words(words, len_index + 1, label)?;
    let len = word_to_usize(&words[len_index])?;
    let data_start = len_index + 1;
    let data_words = len.div_ceil(32);
    ensure_words(words, data_start + data_words, label)?;
    let mut bytes = Vec::with_capacity(data_words * 32);
    for word in &words[data_start..data_start + data_words] {
        bytes.extend(word);
    }
    bytes.truncate(len);
    Ok(bytes)
}

fn encode_uint_call(selector: &str, value: u64) -> String {
    format!("{selector}{value:064x}")
}

fn decimal_value_from_biguint(value: &BigUint) -> Value {
    decimal_value_from_bigint(&BigInt::from_biguint(Sign::Plus, value.clone()))
}

fn decimal_value_from_bigint(value: &BigInt) -> Value {
    Value::Decimal(Decimal::from(value.to_signed_bytes_be()))
}

fn optional_biguint_decimal(value: &Option<BigUint>) -> Value {
    value
        .as_ref()
        .map(|value| Value::Union(1, Box::new(decimal_value_from_biguint(value))))
        .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null)))
}

fn optional_address_value(value: Option<Address20>) -> Value {
    value
        .map(|address| Value::Union(1, Box::new(Value::Fixed(20, address.to_vec()))))
        .unwrap_or_else(|| Value::Union(0, Box::new(Value::Null)))
}

fn scale_to_decimal_6(raw: &BigUint, scale: &Scale) -> BigUint {
    let precision = BigUint::from(1_000_000u64);
    let numerator = raw * &scale.numerator * precision;
    let half = &scale.denominator >> 1usize;
    (numerator + half) / &scale.denominator
}

fn scaled_decimal_value(raw: &BigUint, scale: &Scale) -> Value {
    decimal_value_from_biguint(&scale_to_decimal_6(raw, scale))
}

fn scaled_biguint_to_f64(raw: &BigUint, scale: &Scale) -> Result<f64> {
    let numerator = raw
        .to_f64()
        .ok_or_else(|| anyhow!("decimal numerator does not fit in f64"))?
        * scale
            .numerator
            .to_f64()
            .ok_or_else(|| anyhow!("scale numerator does not fit in f64"))?;
    let denominator = scale
        .denominator
        .to_f64()
        .ok_or_else(|| anyhow!("scale denominator does not fit in f64"))?;
    Ok(numerator / denominator)
}
