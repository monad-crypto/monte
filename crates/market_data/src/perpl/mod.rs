use crate::avro_files::{
    finalize_avro_file, find_avro_file_by_start, live_segment_end_for, live_segment_start_for,
};
use crate::clickhouse::ClickHouseClient;
use crate::config_refresh::{recv_refresh, spawn_config_watcher};
use crate::diagnostics::{DiagnosticSummary, SummarizedDiagnostics, spool_diagnostic_summary};
use crate::evm_rpc::{
    EvmRpcClient, RpcBlockInfo as BlockInfo, RpcLog, hex_seconds_to_ns, parse_hex_u64,
    parse_new_head_message,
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
use num_traits::{One, ToPrimitive, Zero};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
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
mod expiry;
mod market;
mod rpc;
mod types;
mod writer;

use self::{
    app::*, avro::*, checkpoint::*, config::*, decode::*, expiry::*, market::*, rpc::*, types::*,
    writer::*,
};

const PERPL_DATA_DIR_NAME: &str = "perpl";
const DEFAULT_INSTANCE_ADDRESS: &str = "0x34b6552d57a35a1d042ccae1951bd1c370112a6f";
const MINUTE_NS: i64 = 60 * 1_000_000_000;
const THREE_HOURS_NS: i64 = 3 * 60 * 60 * 1_000_000_000;
const DIAGNOSTIC_FLUSH_INTERVAL_SECS: u64 = 60;

// Perpl Exchange ABI:
// https://raw.githubusercontent.com/PerplFoundation/dex-sdk/refs/heads/main/abi/dex/Exchange.json
const ORDER_REQUEST_TOPIC0: &str =
    "0x02d2bf39d2355aaa5486487e934403fd3ba3f88c73ab71938cee11931fddeb7b";
const ORDER_PLACED_TOPIC0: &str =
    "0x5d5d31f82cb7d7cf1b09787031cd282c6accc62145d50de980d298bb340a9aba";
const ORDER_CHANGED_TOPIC0: &str =
    "0xbf5d27a683d1ce858f6095fde2cc9837ba595c533e97576c5ff3de4376ccbf3c";
const ORDER_CANCELLED_TOPIC0: &str =
    "0xe9805f82cb3729e97b234bb6bb4f90ea971e2c274201ff71818ebde153e1b0a6";
const MAKER_ORDER_FILLED_TOPIC0: &str =
    "0xf5f5aef063f495816b6982c44c70c97c8fbec2fa24b73487e6542ce021431214";
const TAKER_ORDER_FILLED_TOPIC0: &str =
    "0x5be6b2e974d9a72428e5cb9cf915a5f991d1c862db8cafc9a121bb99b091cb74";
const ORDER_CANCELLED_BY_ADMIN_TOPIC0: &str =
    "0x3669d8cc87cc659246c535cf34b73f019e2da2a48e04d14093701e877fb6eac6";
const ORDER_CANCELLED_BY_LIQUIDATOR_TOPIC0: &str =
    "0xb52688454dfd5028443d05c10bc78a9ca263b7c7645d2e8bfef428d0e8b3b047";
const ORDER_BATCH_COMPLETED_TOPIC0: &str =
    "0xc2813e86d911b51775079b03b9fcab443ec450bc1634cf75dd578874a0af7add";
const CLEARING_EXPIRED_ORDER_TOPIC0: &str =
    "0xb95e250f9f017dcb1bb1806916771df0c04a269e5f46d5db7519382a0f7bb477";
const CLEARING_INVALID_CLOSE_ORDER_TOPIC0: &str =
    "0xae6369c6e529c86dd87431d10e0db70657c834daa75356e1efd7c0ac79f934b7";
const CLEARING_SELF_MATCHING_ORDER_TOPIC0: &str =
    "0x52d5291dc7b477ebda965d0693c67e6ccec5b3667b530305685465384756d3fd";
const CLEARING_FROZEN_ACCOUNT_ORDER_TOPIC0: &str =
    "0x86ad99b48b2565c9720e33335db58e8c7468d6af03a5e6238b20d4a562f5b8b4";
const CLEARING_REMAINING_LOCK_TOPIC0: &str =
    "0x6d6191eb9e6651b10a6b278ab4d021e3c8b8810a0290234d29d74556915d5dcf";
const MAKER_ORDER_SETTLEMENT_FAILED_TOPIC0: &str =
    "0x1c304023b27262393dcde9fe67af613bc45ee4f8c452b031dc393d074031157b";
const ORDER_POST_FAILED_TOPIC0: &str =
    "0x18a118a5bb122057e420b1bcf7903a57ebc749be0d1981d112c6e257e7bd5e88";
const UNABLE_TO_CANCEL_ORDER_TOPIC0: &str =
    "0xa2f88eaf96334c482f1071c105643f009253e044dc7767b94cd01f787c7d92ad";
const ORDER_REQUEST_V2_TOPIC0: &str =
    "0xb585865280072cb0f2cb5cf0f49f0e0224c09fa012c92c5f33eabf10287b8beb";
const MAKER_ORDER_FILLED_V2_TOPIC0: &str =
    "0xa59d6df87b5cb9e8cca8c09e8f1e240b7a1d4a2ee8f6c636c12ce22b43b82d70";
const TAKER_ORDER_FILLED_V2_TOPIC0: &str =
    "0x9d9bc0117914a61672fc4d289495e1031d64c5f8d4a714db38b52c85856d4999";
const ORDER_EVENT_TOPIC0S: &[&str] = &[
    ORDER_REQUEST_V2_TOPIC0,
    MAKER_ORDER_FILLED_V2_TOPIC0,
    TAKER_ORDER_FILLED_V2_TOPIC0,
    ORDER_REQUEST_TOPIC0,
    POSITION_CLOSED_TOPIC0,
    ORDER_BATCH_COMPLETED_TOPIC0,
    ORDER_PLACED_TOPIC0,
    ORDER_CHANGED_TOPIC0,
    ORDER_CANCELLED_TOPIC0,
    MAKER_ORDER_FILLED_TOPIC0,
    TAKER_ORDER_FILLED_TOPIC0,
    ORDER_CANCELLED_BY_ADMIN_TOPIC0,
    ORDER_CANCELLED_BY_LIQUIDATOR_TOPIC0,
    CLEARING_EXPIRED_ORDER_TOPIC0,
    CLEARING_INVALID_CLOSE_ORDER_TOPIC0,
    CLEARING_SELF_MATCHING_ORDER_TOPIC0,
    CLEARING_FROZEN_ACCOUNT_ORDER_TOPIC0,
    CLEARING_REMAINING_LOCK_TOPIC0,
    MAKER_ORDER_SETTLEMENT_FAILED_TOPIC0,
    ORDER_POST_FAILED_TOPIC0,
    UNABLE_TO_CANCEL_ORDER_TOPIC0,
];
const POSITION_CLOSED_TOPIC0: &str =
    "0x599b5f439ed4daf1f28ae8638e5439d3982e8001fb26dd8f70021b38672eb26f";

type Address20 = [u8; 20];
type Hash32 = [u8; 32];

pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let event_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/perpl_order_event.avsc"))
            .context("failed to parse Perpl order event schema")?,
    ));
    let snapshot_schema = Box::leak(Box::new(
        Schema::parse_str(include_str!("../../schemas/perpl_snapshot.avsc"))
            .context("failed to parse Perpl snapshot schema")?,
    ));
    let config = Config::from_env()?;
    let mut app = App::new(config, event_schema, snapshot_schema).await?;
    app.run().await
}

fn normalized_payload_market(payload: &NormalizedPayload) -> Option<u64> {
    match payload {
        NormalizedPayload::OrderRequest(request) => Some(request.perp_id),
        _ => None,
    }
}

fn clearing_reason(topic0: &str) -> Result<ClearingReason> {
    match topic0 {
        CLEARING_EXPIRED_ORDER_TOPIC0 => Ok(ClearingReason::Expired),
        CLEARING_FROZEN_ACCOUNT_ORDER_TOPIC0 => Ok(ClearingReason::FrozenAccount),
        CLEARING_INVALID_CLOSE_ORDER_TOPIC0 => Ok(ClearingReason::InvalidClose),
        CLEARING_SELF_MATCHING_ORDER_TOPIC0 => Ok(ClearingReason::SelfMatching),
        other => bail!("unsupported clearing topic {other}"),
    }
}

impl ClearingReason {
    fn label(self) -> &'static str {
        match self {
            Self::Expired => "Expired",
            Self::FrozenAccount => "FrozenAccount",
            Self::InvalidClose => "InvalidClose",
            Self::RemainingLockBeyondBalance => "RemainingLockBeyondBalance",
            Self::SelfMatching => "SelfMatching",
        }
    }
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
    data_dir.join("checkpoints").join("perpl.checkpoint.json")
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
        bail!("expected 32-byte word, got {}", word.len());
    }
    Ok(BigUint::from_bytes_be(word))
}

fn word_to_bigint(word: &[u8]) -> Result<BigInt> {
    if word.len() != 32 {
        bail!("expected 32-byte word, got {}", word.len());
    }
    let unsigned = BigUint::from_bytes_be(word);
    if word.first().map(|byte| byte & 0x80 != 0).unwrap_or(false) {
        Ok(BigInt::from_biguint(Sign::Plus, unsigned) - (BigInt::one() << 256usize))
    } else {
        Ok(BigInt::from_biguint(Sign::Plus, unsigned))
    }
}

fn word_to_u64(word: &[u8]) -> Result<u64> {
    word_to_biguint(word)?
        .to_u64()
        .ok_or_else(|| anyhow!("value does not fit in u64"))
}

fn nonzero_word_to_u64(word: &[u8]) -> Result<Option<u64>> {
    let value = word_to_u64(word)?;
    Ok((value != 0).then_some(value))
}

fn word_to_bool(word: &[u8]) -> Result<bool> {
    match word_to_u64(word)? {
        0 => Ok(false),
        1 => Ok(true),
        other => bail!("invalid bool word value {other}"),
    }
}

fn pow10_biguint(exponent: u32) -> BigUint {
    BigUint::from(10u32).pow(exponent)
}

fn parse_decimal_biguint(value: &str) -> Result<BigUint> {
    BigUint::parse_bytes(value.as_bytes(), 10)
        .ok_or_else(|| anyhow!("invalid decimal integer {value}"))
}

fn normalize_symbol(symbol: &str) -> String {
    symbol.replace(['-', '/', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests;
