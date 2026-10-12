use crate::config_refresh::spawn_config_watcher;
use crate::evm_rpc::{EvmRpcClient, RpcLog, hex_seconds_to_ns, parse_hex_u64};
use anyhow::{Context, Result, anyhow, bail};
use apache_avro::{Decimal, Schema, types::Value};
use dotenvy::dotenv;
use num_bigint::{BigInt, BigUint, Sign};
use num_traits::{ToPrimitive, Zero};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{collections::HashMap, env, fs};

mod avro;
mod checkpoint;
mod config;
mod decode;
mod market;
pub(crate) mod normalize;
mod rpc;
mod types;
mod venue;

use self::{
    avro::*, checkpoint::*, config::*, decode::*, market::*, normalize::*, rpc::*, types::*,
    venue::*,
};
use crate::onchain::run::{RunConfig, run};

const DEFAULT_MARKET_SYMBOL: &str = "MON/USDC";
const DEFAULT_MARKET_ADDRESS: &str = "0x065c9d28e428a0db40191a54d33d5b7c71a9c394";
const KURU_DATA_DIR_NAME: &str = "kuru";
const GET_MARKET_PARAMS_SELECTOR: &str = "0x90c9427c";
const TRADE_TOPIC0: &str = "0xf16924fba1c18c108912fcacaac7450c98eb3f2d8c0a3cdf3df7066c08f21581";
const ORDER_CREATED_TOPIC0: &str =
    "0xb81bbaf150467ef3096ed6220cb963abc169bffd2eb88f26c47359ef344cf94c";
const ORDER_CANCELED_TOPIC0: &str =
    "0xd9c089818ef223629c2af53488dc47cf2867f157caca778ce77aaa742b8c1079";
const FLIP_ORDER_CREATED_TOPIC0: &str =
    "0xf81d3fdea8a7ee9c5c09179882e1bce1c513a741146e453167d9e8912c8eb3aa";
const FLIPPED_ORDER_CREATED_TOPIC0: &str =
    "0x49496a41b922bdba3ff7f57bb0992ab1a1a3ee95b5ae5bd7271c67861f018352";
const KURU_MARKET_EVENT_TOPIC0S: &[&str] = &[
    TRADE_TOPIC0,
    ORDER_CREATED_TOPIC0,
    ORDER_CANCELED_TOPIC0,
    FLIP_ORDER_CREATED_TOPIC0,
    FLIPPED_ORDER_CREATED_TOPIC0,
];

type Address20 = [u8; 20];
type Hash32 = [u8; 32];

/// Capture Kuru through the shared on-chain engine: a bounded backfill with
/// `END_BLOCK`, or finalized-block follow mode when it is omitted.
pub async fn run_from_env() -> Result<()> {
    dotenv().ok();

    let config = Config::from_env()?;
    let rpc = RpcClient::new(
        config.http_rpc_url.clone(),
        config.ws_rpc_url.clone(),
        config.rpc_timeout_secs,
    )?;
    let params = KuruVenue::load_params(&rpc, &config.markets).await?;

    // Re-read the market config while running, so markets can be added or
    // removed without restarting the writer.
    let watcher_rpc = rpc.clone();
    let refresh = spawn_config_watcher(
        &["MARKET_DATA_CONFIG", "KURU_MARKET_DATA_CONFIG"],
        move || {
            let rpc = watcher_rpc.clone();
            async move {
                let markets = Config::from_env()?.markets;
                let params = KuruVenue::load_params(&rpc, &markets).await?;
                Ok(KuruConfigRefresh { markets, params })
            }
        },
    )?;

    let venue = KuruVenue::new(
        config.markets.clone(),
        params,
        config.write_start_ns,
        config.write_end_ns,
        refresh,
    );
    // Kuru predates the engine: its services treat an absent END_BLOCK as live.
    let run_config = RunConfig::from_env_default_follow(config.end_block.is_none())?;
    run(
        venue,
        rpc.evm().clone(),
        &run_config,
        "kuru-market-data-writer",
    )
    .await
}

fn live_instrument_symbol(symbol: &str) -> String {
    let normalized = symbol
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .flat_map(char::to_uppercase)
        .collect::<String>();
    if normalized.is_empty() {
        "UNKNOWN".to_string()
    } else {
        normalized
    }
}

fn price_raw_to_f64(raw: u64, scale: u64) -> Result<f64> {
    if scale == 0 {
        bail!("price scale must be positive");
    }
    Ok(raw as f64 / scale as f64)
}

fn scaled_biguint_to_f64(raw: &BigUint, scale: &BigUint) -> Result<f64> {
    if scale.is_zero() {
        bail!("decimal scale must be positive");
    }
    let numerator = raw
        .to_f64()
        .ok_or_else(|| anyhow!("decimal numerator does not fit in f64"))?;
    let denominator = scale
        .to_f64()
        .ok_or_else(|| anyhow!("decimal scale does not fit in f64"))?;
    Ok(numerator / denominator)
}

fn decimal_value_from_biguint(value: &BigUint) -> Value {
    Value::Decimal(Decimal::from(encode_decimal_bytes(value)))
}

fn round_to_scale_6(raw: &BigUint, scale: &BigUint) -> BigUint {
    let precision = BigUint::from(1_000_000u64);
    if scale.is_zero() {
        return raw * precision;
    }
    let half = scale >> 1usize;
    ((raw * &precision) + half) / scale
}

fn encode_decimal_bytes(value: &BigUint) -> Vec<u8> {
    if value.is_zero() {
        return vec![0];
    }
    let bigint = BigInt::from_biguint(Sign::Plus, value.clone());
    let mut bytes = bigint.to_signed_bytes_be();
    if bytes.first().map(|byte| byte & 0x80 != 0).unwrap_or(false) {
        let mut prefixed = Vec::with_capacity(bytes.len() + 1);
        prefixed.push(0);
        prefixed.extend(bytes);
        return prefixed;
    }
    bytes.shrink_to_fit();
    bytes
}

fn parse_markets(file_config: Option<&KuruMarketDataConfigFile>) -> Result<Vec<MarketConfig>> {
    if let Some(file_config) = file_config {
        if file_config.markets.is_empty() {
            bail!("market data config must contain at least one market");
        }
        return market_configs_from_file(&file_config.markets);
    }

    let symbol = env::var("MARKET_SYMBOL").unwrap_or_else(|_| DEFAULT_MARKET_SYMBOL.to_string());
    let address = env::var("MARKET_ADDRESS").unwrap_or_else(|_| DEFAULT_MARKET_ADDRESS.to_string());
    Ok(vec![MarketConfig {
        symbol,
        address: parse_address(&address)?,
    }])
}

fn market_configs_from_file(markets: &[KuruMarketDataConfigMarket]) -> Result<Vec<MarketConfig>> {
    markets
        .iter()
        .map(|market| {
            Ok(MarketConfig {
                symbol: market.symbol.clone(),
                address: parse_address(&market.address)?,
            })
        })
        .collect()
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

fn word_to_u64(word: &[u8]) -> Result<u64> {
    word_to_biguint(word)?
        .to_u64()
        .ok_or_else(|| anyhow!("value does not fit in u64"))
}

fn uint_word_to_u64(word: &[u8]) -> Result<u64> {
    word_to_u64(word)
}

fn word_to_address(word: &[u8]) -> Result<Address20> {
    if word.len() != 32 {
        bail!("expected 32-byte word, got {}", word.len());
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&word[12..32]);
    Ok(out)
}

fn bool_word_to_side(word: &[u8]) -> Result<Side> {
    match word.last().copied().unwrap_or(0) {
        0 => Ok(Side::Sell),
        1 => Ok(Side::Buy),
        value => bail!("invalid bool word last byte {value}"),
    }
}

fn pow10_biguint(exponent: u32) -> BigUint {
    BigUint::from(10u32).pow(exponent)
}

#[cfg(test)]
mod tests;
