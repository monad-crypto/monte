use algo_mm_config::{SignalConfig, SignalSamplingConfig};
use algo_mm_core::{SignalId, Timestamp};
use algo_mm_engine::MarketDataEngine;
use algo_mm_signals::{SignalSnapshot, SignalValue};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;

pub(crate) fn signal_column(signal: &SignalConfig) -> String {
    if signal.signal_type.as_deref() == Some("BookField") {
        let side = signal.params.get("side").and_then(JsonValue::as_str);
        let field = signal.params.get("field").and_then(JsonValue::as_str);
        let level = signal.params.get("level").and_then(JsonValue::as_u64);
        if let (Some(side), Some(field), Some(level)) = (side, field, level) {
            return format!("best_{side}_{field}_{level}");
        }
    }
    if signal.signal_type.as_deref() == Some("BlockchainAttr") {
        if let Some(attr) = signal.params.get("attr").and_then(JsonValue::as_str) {
            return match attr {
                "BlockNumber" => "block_number".to_owned(),
                "TransactionIndex" => "transaction_index".to_owned(),
                "LogIndex" => "log_index".to_owned(),
                "TransactionHash" => "transaction_hash".to_owned(),
                _ => signal
                    .id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "signal".to_owned()),
            };
        }
    }
    if signal.signal_type.as_deref() == Some("TradeAttrImpulse") {
        if let Some(attr) = signal.params.get("attr").and_then(JsonValue::as_str) {
            return match attr {
                "side" => "trade_side".to_owned(),
                "price" => "trade_price".to_owned(),
                "quantity" => "trade_quantity".to_owned(),
                "signed_quantity" => "trade_signed_quantity".to_owned(),
                _ => signal
                    .id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "signal".to_owned()),
            };
        }
    }
    if signal.signal_type.as_deref() == Some("TradePacketAccumulatorImpulse") {
        if let Some(attr) = signal.params.get("attr").and_then(JsonValue::as_str) {
            return match attr {
                "count" => "trade_packet_count".to_owned(),
                "quantity" => "trade_packet_quantity".to_owned(),
                "signed_quantity" => "trade_packet_signed_quantity".to_owned(),
                "average_price" => "trade_packet_average_price".to_owned(),
                "notional" => "trade_packet_notional".to_owned(),
                "buy_notional" => "trade_packet_buy_notional".to_owned(),
                "sell_notional" => "trade_packet_sell_notional".to_owned(),
                "min_price" => "trade_packet_min_price".to_owned(),
                "max_price" => "trade_packet_max_price".to_owned(),
                _ => signal
                    .id
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_else(|| "signal".to_owned()),
            };
        }
    }

    signal
        .id
        .as_ref()
        .map(ToString::to_string)
        .unwrap_or_else(|| "signal".to_owned())
}

pub(crate) fn signal_labels_from_config(
    config: &SignalSamplingConfig,
) -> BTreeMap<SignalId, String> {
    config
        .signals
        .iter()
        .filter_map(|signal| {
            signal
                .id
                .as_ref()
                .map(|id| (id.clone(), trace_signal_label(signal)))
        })
        .collect()
}

fn trace_signal_label(signal: &SignalConfig) -> String {
    let signal_type = signal.signal_type.as_deref().unwrap_or("Signal");
    let instrument = signal
        .params
        .get("instrument")
        .and_then(JsonValue::as_str)
        .unwrap_or("");
    match signal_type {
        "PriceForSize" => {
            let target_qty = signal
                .params
                .get("target_qty")
                .map(json_label_value)
                .unwrap_or_else(|| "?".to_owned());
            let metric = signal
                .params
                .get("metric")
                .and_then(JsonValue::as_str)
                .unwrap_or("mean");
            format!("PriceForSize({instrument}, target_qty={target_qty}, metric={metric})")
        }
        "PriceForNotional" => {
            let target_notional = signal
                .params
                .get("target_notional")
                .map(json_label_value)
                .unwrap_or_else(|| "?".to_owned());
            let metric = signal
                .params
                .get("metric")
                .and_then(JsonValue::as_str)
                .unwrap_or("mean");
            format!(
                "PriceForNotional({instrument}, target_notional={target_notional}, metric={metric})"
            )
        }
        "Midpoint" if !instrument.is_empty() => format!("Midpoint({instrument})"),
        _ => signal_column(signal),
    }
}

fn json_label_value(value: &JsonValue) -> String {
    match value {
        JsonValue::String(value) => value.clone(),
        JsonValue::Number(value) => value.to_string(),
        JsonValue::Bool(value) => value.to_string(),
        JsonValue::Null => "null".to_owned(),
        JsonValue::Array(_) | JsonValue::Object(_) => value.to_string(),
    }
}
pub(crate) fn timestamp_iso(timestamp_ns: Timestamp) -> String {
    let seconds = (timestamp_ns / 1_000_000_000) as i64;
    let nanos = (timestamp_ns % 1_000_000_000) as u32;
    DateTime::<Utc>::from_timestamp(seconds, nanos)
        .map(|timestamp| timestamp.to_rfc3339_opts(SecondsFormat::Nanos, true))
        .unwrap_or_else(|| timestamp_ns.to_string())
}

/// Formats a sampled value for the output CSV.
///
/// Numbers keep 15 significant digits, then drop trailing zeros. A fixed
/// number of decimal places would round prices of low-priced assets to a
/// coarse relative step (six places is about 1 bp at 0.01). Fifteen digits is
/// as many as an `f64` reliably holds, so it keeps the value while dropping
/// last-bit arithmetic noise: an average of trades at 1582.26 is written as
/// `1582.26`, not `1582.2599999999998`.
pub(crate) fn format_signal_value(value: &SignalValue) -> String {
    match value {
        SignalValue::Number(value) => format_number(*value),
        SignalValue::Integer(value) => value.to_string(),
        SignalValue::Text(value) => value.clone(),
    }
}

const SIGNIFICANT_DIGITS: usize = 15;

fn format_number(value: f64) -> String {
    if !value.is_finite() {
        return value.to_string();
    }
    // Round to the significant digits in scientific notation, then print the
    // rounded value as its shortest plain decimal.
    let rounded = format!("{value:.precision$e}", precision = SIGNIFICANT_DIGITS - 1);
    rounded
        .parse::<f64>()
        .expect("Rust parses its own float formatting")
        .to_string()
}

pub(crate) fn formatted_signal_snapshot(engine: &MarketDataEngine, id: &SignalId) -> String {
    let snapshot = engine.signal_snapshot(id);
    formatted_signal_snapshot_ref(snapshot.as_ref())
}

pub(crate) fn formatted_signal_snapshot_ref(snapshot: Option<&SignalSnapshot>) -> String {
    snapshot
        .filter(|snapshot| snapshot.is_valid)
        .map(|snapshot| format_signal_value(&snapshot.value))
        .unwrap_or_default()
}
