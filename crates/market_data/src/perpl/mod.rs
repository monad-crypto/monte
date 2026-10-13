use crate::clickhouse::ClickHouseClient;
use crate::diagnostics::{DiagnosticSummary, SummarizedDiagnostics, spool_diagnostic_summary};
use crate::evm_rpc::{EvmRpcClient, RpcLog, hex_seconds_to_ns, parse_hex_u64};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Decimal, Schema, types::Value};
use dotenvy::dotenv;
use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{One, ToPrimitive, Zero};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap},
    env,
    fs::{self},
    path::PathBuf,
};
use tokio::time::Duration;

mod avro;
mod book;
mod checkpoint;
mod config;
mod decode;
mod expired;
mod market;
mod normalize_events;
mod recover;
mod state;
mod types;
mod venue;

use self::{
    avro::*, checkpoint::*, config::*, decode::*, market::*, normalize_events::*, recover::*,
    state::*, types::*, venue::*,
};
use crate::onchain::run::{RunConfig, run, run_with_source};
use crate::onchain::source::ClickHouseLogSource;

const PERPL_DATA_DIR_NAME: &str = "perpl";
const DEFAULT_INSTANCE_ADDRESS: &str = "0x34b6552d57a35a1d042ccae1951bd1c370112a6f";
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

/// Report what a live resume would recover, and change nothing.
///
/// `Engine::open` only says "starting from an empty book", which does not say
/// which market held it back. The resume point is the oldest `last_position`
/// across configured markets, so one market with a stale or degenerate
/// snapshot decides it for all of them, and that is invisible from outside.
pub fn explain_seed_from_env() -> Result<()> {
    dotenv().ok();
    let config = Config::from_env()?;
    let root =
        PathBuf::from(std::env::var("MARKET_DATA_ROOT").context("MARKET_DATA_ROOT is required")?);
    println!("perpl seed report, root {}", root.display());
    let mut oldest: Option<(u64, u64)> = None;
    for market in &config.markets {
        match recover(&root, std::slice::from_ref(market), i64::MAX)? {
            Some(seed) => {
                let position = seed
                    .state
                    .markets
                    .first()
                    .and_then(|state| state.last_position.as_ref());
                match position {
                    Some(position) => {
                        println!(
                            "  market {:<6} last_position block {} log {}",
                            market.id, position.block_number, position.log_index
                        );
                        oldest = Some(match oldest {
                            Some(seen) if seen.0 <= position.block_number => seen,
                            _ => (position.block_number, market.id),
                        });
                    }
                    None => println!("  market {:<6} snapshot without a position", market.id),
                }
            }
            None => println!("  market {:<6} nothing to recover", market.id),
        }
    }
    match oldest {
        Some((block, market)) => println!(
            "resume point: block {block}, held by market {market}; \
             a START_BLOCK above {} starts from an empty book",
            block + 1
        ),
        None => println!("resume point: none, capture would start from an empty book"),
    }
    Ok(())
}

/// Capture Perpl through the shared on-chain engine: a bounded backfill with
/// `END_BLOCK`, or finalized-block follow mode when it is omitted.
pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let rpc = EvmRpcClient::new(
        config.http_rpc_url.clone(),
        Some(config.ws_rpc_url.clone()),
        config.rpc_timeout_secs,
    )?;
    let venue = PerplVenue::new(
        config.instance_address,
        config.markets.clone(),
        config.write_start_ns,
        config.write_end_ns,
        Duration::from_secs(DIAGNOSTIC_FLUSH_INTERVAL_SECS),
    );
    let run_config = RunConfig::from_env()?;
    let publisher = "perpl-market-data-writer";

    // A bounded backfill can read its logs from the ClickHouse mirror, which
    // is far faster over long ranges than eth_getLogs.
    match (&config.clickhouse_url, config.end_block) {
        (Some(url), Some(_)) => {
            let source = ClickHouseLogSource::new(
                ClickHouseClient::new(url, config.rpc_timeout_secs)?,
                rpc.clone(),
            );
            run_with_source(venue, &source, rpc, &run_config, publisher).await
        }
        _ => run(venue, rpc, &run_config, publisher).await,
    }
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

/// A `uint256` the contract itself produced, which is bounded in practice.
/// Too wide means we have misread the log, so say so rather than guess.
fn word_to_u64(word: &[u8]) -> Result<u64> {
    let value = word_to_biguint(word)?;
    value
        .to_u64()
        .ok_or_else(|| anyhow!("value {value} does not fit in u64"))
}

/// A `uint256` the *caller* chose, clamped rather than rejected.
///
/// Every field of `OrderRequest`/`V2` is the caller's `OrderDesc` echoed
/// verbatim: the exchange emits the request log before validating it, and
/// submitting orders is permissionless, so a rejected order is still mined.
/// `lastExecutionBlock`, `maxMatches` and `leverageHdths` are not bounded
/// above at all. Failing here would let anyone halt Perpl capture for the
/// price of one transaction, which is what stopped it on 2026-09-23, so this
/// saturates the way the Perpl SDK's own decoder does.
fn caller_word_to_u64(word: &[u8]) -> Result<u64> {
    Ok(word_to_biguint(word)?.to_u64().unwrap_or(u64::MAX))
}

fn nonzero_caller_word_to_u64(word: &[u8]) -> Result<Option<u64>> {
    let value = caller_word_to_u64(word)?;
    Ok((value != 0).then_some(value))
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

fn normalize_symbol(symbol: &str) -> String {
    symbol.replace(['-', '/', '_'], "").to_ascii_uppercase()
}

#[cfg(test)]
mod tests;
