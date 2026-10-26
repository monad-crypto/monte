//! Helpers every recorder shares.
//!
//! Each websocket writer used to carry its own copy of these. They were
//! identical apart from the venue named in error text, which is now an
//! argument, so a fix to one (an alias, a bound) reaches every venue.

use algo_mm_core::Side;
use anyhow::{Context, Result, anyhow, bail, ensure};
use apache_avro::{Codec, types::Value};
use chrono::Utc;
use serde_json::Value as JsonValue;
use std::{collections::HashSet, env, time::Duration};
use tokio::signal::unix::{Signal, SignalKind, signal};

/// SIGINT or SIGTERM, the ways a recorder is asked to stop: systemd stops
/// recorder units with SIGINT. Without a handler either one kills the process
/// before it finalizes its open files, which then sit unannounced until a
/// repair. Register once, before connecting, so a signal that arrives while
/// the connection is still opening is held until the loop reads it.
pub(crate) struct ShutdownSignal {
    interrupt: Signal,
    terminate: Signal,
}

impl ShutdownSignal {
    pub(crate) fn new() -> Result<Self> {
        Ok(Self {
            interrupt: signal(SignalKind::interrupt()).context("failed to handle SIGINT")?,
            terminate: signal(SignalKind::terminate()).context("failed to handle SIGTERM")?,
        })
    }

    pub(crate) async fn recv(&mut self) {
        tokio::select! {
            _ = self.interrupt.recv() => {}
            _ = self.terminate.recv() => {}
        }
    }
}

/// One market in an on-chain venue's market-data config.
pub(crate) trait ConfiguredMarket {
    fn symbol(&self) -> &str;
    fn address(&self) -> &str;
    /// Whatever else the venue requires of this market.
    fn validate(&self) -> Result<()>;
}

/// Every market validates, and no two share a symbol or an address. A
/// duplicate would quietly give two markets one archive partition.
pub(crate) fn validate_markets<M: ConfiguredMarket>(venue: &str, markets: &[M]) -> Result<()> {
    ensure!(!markets.is_empty(), "no {venue} markets configured");
    let mut symbols = HashSet::new();
    let mut addresses = HashSet::new();
    for market in markets {
        market.validate()?;
        ensure!(
            symbols.insert(market.symbol()),
            "duplicate {venue} symbol {}",
            market.symbol()
        );
        ensure!(
            addresses.insert(market.address().to_ascii_lowercase()),
            "duplicate {venue} market address {}",
            market.address()
        );
    }
    Ok(())
}

/// A contract address a config names, named by venue when it is wrong.
pub(crate) fn validate_market_address(venue: &str, address: &str) -> Result<()> {
    algo_mm_venues::evm::hex::parse_contract_address(address)
        .with_context(|| format!("invalid {venue} address {address}"))?;
    Ok(())
}

/// The first of `keys` that is set.
pub fn env_var_any(keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| env::var(key).ok())
}

/// `AVRO_CODEC`, resolved once at startup and turned into a [`Codec`] per file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AvroCodecChoice {
    Null,
    Deflate,
    Zstandard,
}

impl AvroCodecChoice {
    pub(crate) fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "null" => Ok(Self::Null),
            "deflate" => Ok(Self::Deflate),
            "zstandard" | "zstd" => Ok(Self::Zstandard),
            other => bail!("unsupported AVRO_CODEC {other}"),
        }
    }

    /// `AVRO_CODEC`, defaulting to zstandard.
    pub fn from_env() -> Result<Self> {
        env::var("AVRO_CODEC")
            .ok()
            .map(|value| Self::parse(&value))
            .transpose()
            .map(|choice| choice.unwrap_or(Self::Zstandard))
    }

    pub fn codec(self) -> Codec {
        match self {
            Self::Null => Codec::Null,
            Self::Deflate => Codec::Deflate,
            Self::Zstandard => Codec::Zstandard(Default::default()),
        }
    }
}

/// Segment window used when `SEGMENT_SECONDS` is unset: 15 minutes, the
/// production setting and the on-chain recorder's default.
const DEFAULT_SEGMENT_SECONDS: u64 = 900;

/// `SEGMENT_SECONDS` (or `SEGMENT_INTERVAL_SECONDS`); unset means
/// [`DEFAULT_SEGMENT_SECONDS`].
pub(crate) fn parse_segment_duration_env() -> Result<Option<Duration>> {
    let Ok(value) = env::var("SEGMENT_SECONDS").or_else(|_| env::var("SEGMENT_INTERVAL_SECONDS"))
    else {
        return Ok(Some(Duration::from_secs(DEFAULT_SEGMENT_SECONDS)));
    };
    let secs: u64 = value.parse().context("invalid SEGMENT_SECONDS")?;
    if secs == 0 {
        bail!("SEGMENT_SECONDS must be greater than zero");
    }
    Ok(Some(Duration::from_secs(secs)))
}

pub(crate) fn now_timestamp_ns() -> Result<i64> {
    Utc::now()
        .timestamp_nanos_opt()
        .ok_or_else(|| anyhow!("current timestamp out of range"))
}

/// A venue-reported decimal string as a finite `f64`.
pub(crate) fn parse_decimal_f64(venue: &str, value: &str, field: &str) -> Result<f64> {
    let parsed = value
        .parse::<f64>()
        .with_context(|| format!("invalid {venue} {field}: {value}"))?;
    if parsed.is_finite() {
        Ok(parsed)
    } else {
        bail!("invalid non-finite {venue} {field}: {value}");
    }
}

pub(crate) fn timestamp_ms_to_ns(venue: &str, value: i64) -> Result<i64> {
    value
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow!("{venue} timestamp overflows nanoseconds: {value}"))
}

pub(crate) fn json_scalar_to_string(value: &JsonValue) -> String {
    match value {
        JsonValue::String(value) => value.clone(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Null | JsonValue::Array(_) | JsonValue::Object(_) => value.to_string(),
    }
}

/// A nullable field, as every recording schema declares it: `["null", T]`.
pub(crate) fn optional_value(value: Option<Value>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(value)),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

/// A nullable `long`, as every recording schema declares it: `["null", "long"]`.
pub(crate) fn optional_long_value(value: Option<i64>) -> Value {
    optional_value(value.map(Value::Long))
}

/// The recording schemas' side enums, whose symbols are `[Reserved0, Buy, Sell]`.
pub(crate) fn side_avro_enum(side: Side) -> Value {
    match side {
        Side::Buy => Value::Enum(1, "Buy".to_string()),
        Side::Sell => Value::Enum(2, "Sell".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// systemd stops recorder units with SIGINT, and SIGTERM is the other
    /// usual stop. Each has to reach the recorder's loop, which then finalizes
    /// its files, rather than kill the process before it can.
    #[tokio::test]
    async fn a_stop_signal_reaches_the_recorder_loop_instead_of_killing_it() {
        let mut shutdown = ShutdownSignal::new().expect("signal handlers");
        for signal in ["-INT", "-TERM"] {
            let status = std::process::Command::new("kill")
                .args([signal, &std::process::id().to_string()])
                .status()
                .expect("kill");
            assert!(status.success());
            tokio::time::timeout(Duration::from_secs(5), shutdown.recv())
                .await
                .unwrap_or_else(|_| panic!("{signal} did not reach the loop"));
        }
    }

    #[test]
    fn codec_names_are_case_and_alias_tolerant() {
        assert_eq!(
            AvroCodecChoice::parse(" ZSTD ").unwrap(),
            AvroCodecChoice::Zstandard
        );
        assert_eq!(
            AvroCodecChoice::parse("Deflate").unwrap(),
            AvroCodecChoice::Deflate
        );
        assert!(AvroCodecChoice::parse("snappy").is_err());
    }

    #[test]
    fn decimal_errors_name_the_venue() {
        let error = parse_decimal_f64("Bybit", "NaN", "price").unwrap_err();
        assert_eq!(error.to_string(), "invalid non-finite Bybit price: NaN");
        assert_eq!(parse_decimal_f64("OKX", "1.5", "size").unwrap(), 1.5);
    }
}
