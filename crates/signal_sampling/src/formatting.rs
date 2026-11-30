use algo_mm_config::{SignalConfig, SignalSamplingConfig};
use algo_mm_core::{SignalId, Timestamp};
use algo_mm_engine::MarketDataEngine;
use algo_mm_signals::{SignalSnapshot, SignalValue};
use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::Value as JsonValue;
use std::collections::BTreeMap;
use std::fmt::Write as _;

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
    let mut out = String::new();
    write_signal_value(&mut out, value);
    out
}

/// Appends [`format_signal_value`]'s text for `value` to `out`.
pub(crate) fn write_signal_value(out: &mut String, value: &SignalValue) {
    match value {
        SignalValue::Number(value) => write_number(out, *value),
        SignalValue::Integer(value) => {
            write!(out, "{value}").expect("write to String");
        }
        SignalValue::Text(value) => out.push_str(value),
    }
}

const SIGNIFICANT_DIGITS: usize = 15;

/// Writes `value` rounded to [`SIGNIFICANT_DIGITS`], as the shortest plain
/// decimal of the rounded `f64`.
///
/// The digits come straight from one correctly rounded scientific format.
/// Distinct decimals of at most 15 significant digits never map to the same
/// normal `f64` (`f64::DIGITS` is 15), so the shortest decimal that reads back
/// as the rounded value is those digits with trailing zeros dropped. Parsing
/// them and printing the result, as [`write_number_reparsed`] does, gives the
/// same text more slowly. Subnormals hold fewer digits, and rounding near
/// `f64::MAX` can overflow, so those take that path.
fn write_number(out: &mut String, value: f64) {
    let magnitude = value.abs();
    if !(magnitude == 0.0 || (f64::MIN_POSITIVE..=1e300).contains(&magnitude)) {
        write_number_reparsed(out, value);
        return;
    }
    let mut scientific = StackBuffer::new();
    write!(scientific, "{value:.precision$e}", precision = SIGNIFICANT_DIGITS - 1)
        .expect("15 significant digits fit the buffer");
    let text = scientific.as_str();
    let (mantissa, exponent) = text.split_once('e').expect("scientific format has an exponent");
    let exponent: i32 = exponent.parse().expect("scientific exponent is an integer");
    let (negative, mantissa) = match mantissa.strip_prefix('-') {
        Some(mantissa) => (true, mantissa),
        None => (false, mantissa),
    };
    let mut digits = [0u8; SIGNIFICANT_DIGITS];
    let mut count = 0;
    for byte in mantissa.bytes().filter(u8::is_ascii_digit) {
        digits[count] = byte;
        count += 1;
    }
    debug_assert_eq!(count, SIGNIFICANT_DIGITS);
    while count > 1 && digits[count - 1] == b'0' {
        count -= 1;
    }
    let digits = &digits[..count];
    if negative {
        out.push('-');
    }
    if digits == b"0" {
        out.push('0');
        return;
    }
    // The first digit is in the 10^exponent place.
    if exponent < 0 {
        out.push_str("0.");
        for _ in 0..(-exponent - 1) {
            out.push('0');
        }
        out.push_str(ascii(digits));
    } else {
        let integer_digits = exponent as usize + 1;
        if digits.len() <= integer_digits {
            out.push_str(ascii(digits));
            for _ in digits.len()..integer_digits {
                out.push('0');
            }
        } else {
            out.push_str(ascii(&digits[..integer_digits]));
            out.push('.');
            out.push_str(ascii(&digits[integer_digits..]));
        }
    }
}

/// [`write_number`] by rounding through text and parsing it back: the
/// reference behavior, used where the fast path's digit argument does not
/// hold.
fn write_number_reparsed(out: &mut String, value: f64) {
    if !value.is_finite() {
        write!(out, "{value}").expect("write to String");
        return;
    }
    let rounded = format!("{value:.precision$e}", precision = SIGNIFICANT_DIGITS - 1);
    let rounded = rounded
        .parse::<f64>()
        .expect("Rust parses its own float formatting");
    write!(out, "{rounded}").expect("write to String");
}

fn ascii(digits: &[u8]) -> &str {
    std::str::from_utf8(digits).expect("ASCII digits")
}

/// A fixed buffer for one scientific-format number, so formatting a value
/// does not allocate.
struct StackBuffer {
    bytes: [u8; 32],
    len: usize,
}

impl StackBuffer {
    fn new() -> Self {
        Self {
            bytes: [0; 32],
            len: 0,
        }
    }

    fn as_str(&self) -> &str {
        std::str::from_utf8(&self.bytes[..self.len]).expect("formatted text is UTF-8")
    }
}

impl std::fmt::Write for StackBuffer {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let end = self.len + text.len();
        let slot = self.bytes.get_mut(self.len..end).ok_or(std::fmt::Error)?;
        slot.copy_from_slice(text.as_bytes());
        self.len = end;
        Ok(())
    }
}

pub(crate) fn formatted_signal_snapshot(engine: &MarketDataEngine, id: &SignalId) -> String {
    let mut out = String::new();
    write_signal_snapshot(&mut out, engine.signal_snapshot(id).as_ref());
    out
}

/// Appends a sampled cell for `snapshot` to `out`: its value, or nothing
/// when it is missing or invalid.
pub(crate) fn write_signal_snapshot(out: &mut String, snapshot: Option<&SignalSnapshot>) {
    if let Some(snapshot) = snapshot.filter(|snapshot| snapshot.is_valid) {
        write_signal_value(out, &snapshot.value);
    }
}

#[cfg(test)]
mod tests {
    use super::{write_number, write_number_reparsed};

    fn fast(value: f64) -> String {
        let mut out = String::new();
        write_number(&mut out, value);
        out
    }

    fn reparsed(value: f64) -> String {
        let mut out = String::new();
        write_number_reparsed(&mut out, value);
        out
    }

    #[test]
    fn digits_from_one_format_match_reparsing_the_rounded_value() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move || {
            // xorshift64*
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state.wrapping_mul(0x2545_f491_4f6c_dd1d)
        };
        let edges = [
            0.0,
            -0.0,
            f64::MIN_POSITIVE,
            f64::MAX,
            -f64::MAX,
            1e300,
            9.999_999_999_999_999e299,
            5e-324,
            0.999_999_999_999_999_9,
            9.999_999_999_999_995,
            99_999_999_999_999.95,
            1e15,
            1e16,
            123_456_789_012_345_680_000.0,
        ];
        for value in edges {
            assert_eq!(fast(value), reparsed(value), "{value:?}");
        }
        for _ in 0..200_000 {
            // Any bit pattern, so every exponent and sign.
            let value = f64::from_bits(next());
            assert_eq!(fast(value), reparsed(value), "{value:?}");
            // Prices and quantities: a few digits, sometimes with noise.
            let cents = (next() % 100_000_000) as f64 / 100.0;
            let noisy = cents * (1.0 + (next() % 3) as f64 * f64::EPSILON);
            assert_eq!(fast(noisy), reparsed(noisy), "{noisy:?}");
            let ratio = (next() as f64 / u64::MAX as f64) * 10f64.powi((next() % 30) as i32 - 15);
            assert_eq!(fast(ratio), reparsed(ratio), "{ratio:?}");
        }
    }
}
