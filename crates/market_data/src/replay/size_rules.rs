//! An instrument's order size rules, as its recording describes its market:
//! what a simulation sizes orders by, as live trading reads them from the
//! venue at startup.
//!
//! The rules come from the market's definition in its newest segment's
//! header, or its `legacy-market.json` sidecar for a market recorded before
//! its venue wrote definitions (see [`super::recorded_markets`]). They are
//! read as raw JSON fields rather than through the venue's definition type,
//! so a definition that has gained a field still reads.

use super::recorded_markets::{RecordedMarket, recorded_market};
use anyhow::{Context, Result};
use serde_json::Value;
use std::path::Path;

/// What a recording says about an instrument's order sizes.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RecordedSizeRules {
    /// Size units per unit of the instrument: every size is a whole number
    /// of `1 / size_units`.
    pub size_units: Option<f64>,
    /// The least an order may be worth, in quote.
    pub min_notional: Option<f64>,
    /// The least quantity an order may be.
    pub min_quantity: Option<f64>,
}

/// The size rules `instrument`'s recording under `market_data_root` gives,
/// or `None` for a venue whose recordings carry none or an instrument with
/// no recording:
///
/// - KURU2: its size grid, and its minimum order value;
/// - Perpl: its lot size;
/// - Kuru: its size grid, and its minimum order size;
/// - Crystal: its minimum order value;
/// - HelloTrade: its quantity step and minimum quantity.
///
/// A limit a venue's older segments were recorded without is absent.
pub fn recorded_size_rules(
    market_data_root: &Path,
    instrument: &str,
) -> Result<Option<RecordedSizeRules>> {
    let Some((venue, symbol)) = instrument.split_once('.') else {
        return Ok(None);
    };
    let (stream, read): (&str, fn(&Value) -> Result<RecordedSizeRules>) = match venue {
        "KURU2" => ("kuru2/incremental", kuru2_rules),
        "PERPL" => ("perpl/order_events", perpl_rules),
        "KURU1" | "KURU" => ("kuru/incremental", kuru_rules),
        "CRYSTAL" => ("crystal/incremental", crystal_rules),
        "HELLOTRADE" => ("hellotrade/events", hellotrade_rules),
        _ => return Ok(None),
    };
    // Recordings name a market as its venue's archive does: `KURU1` is `KURU`.
    let recorded_name = format!("{}.{symbol}", algo_mm_core::persisted_venue(venue));
    let Some((dir, found)) =
        recorded_market::<Value, Value>(&market_data_root.join(stream), &recorded_name)?
    else {
        return Ok(None);
    };
    let market = match &found {
        RecordedMarket::Definition(definition) => definition,
        RecordedMarket::Legacy(legacy) => &legacy.market,
    };
    read(market)
        .with_context(|| format!("{instrument}'s market in {stream}/{dir}"))
        .map(Some)
}

/// `size_precision` raw units per base unit, and `min_quote_notional` quote
/// atoms at `quote_decimals`.
fn kuru2_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let size_precision = decimal(definition, "size_precision")?
        .context("has no size_precision")?;
    let min_notional = match decimal(definition, "min_quote_notional")? {
        Some(atoms) => {
            let decimals = definition["quote_decimals"]
                .as_u64()
                .context("has no quote_decimals")?;
            Some(atoms / 10f64.powi(i32::try_from(decimals)?))
        }
        None => None,
    };
    Ok(RecordedSizeRules {
        size_units: Some(size_precision),
        min_notional,
        min_quantity: None,
    })
}

/// Whole lots of `10^-size_decimals`.
fn perpl_rules(market: &Value) -> Result<RecordedSizeRules> {
    let decimals = market["size_decimals"]
        .as_u64()
        .context("has no size_decimals")?;
    Ok(RecordedSizeRules {
        size_units: Some(10f64.powi(i32::try_from(decimals)?)),
        min_notional: None,
        min_quantity: None,
    })
}

/// `size_precision` raw units per base unit, and `min_size` raw units.
fn kuru_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let size_precision = decimal(definition, "size_precision")?;
    let min_quantity = match (decimal(definition, "min_size")?, size_precision) {
        (Some(min_size), Some(precision)) => Some(min_size / precision),
        _ => None,
    };
    Ok(RecordedSizeRules {
        size_units: size_precision,
        min_notional: None,
        min_quantity,
    })
}

/// `min_size` quote atoms at `quote_decimals`: the quote an order must lock.
fn crystal_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let min_notional = match decimal(definition, "min_size")? {
        Some(atoms) => {
            let decimals = definition["quote_decimals"]
                .as_u64()
                .context("has no quote_decimals")?;
            Some(atoms / 10f64.powi(i32::try_from(decimals)?))
        }
        None => None,
    };
    Ok(RecordedSizeRules {
        size_units: None,
        min_notional,
        min_quantity: None,
    })
}

/// Whole steps of `quantity_increment`, and `min_quantity`, both decimal text.
fn hellotrade_rules(definition: &Value) -> Result<RecordedSizeRules> {
    let number = |field: &str| -> Result<Option<f64>> {
        definition[field]
            .as_str()
            .map(|text| {
                text.parse::<f64>()
                    .with_context(|| format!("{field} {text:?} is not a number"))
            })
            .transpose()
    };
    let size_units = match number("quantity_increment")? {
        Some(step) => Some(
            units_per_step(step)
                .with_context(|| format!("quantity_increment {step} is not one over a whole number"))?,
        ),
        None => None,
    };
    Ok(RecordedSizeRules {
        size_units,
        min_notional: None,
        min_quantity: number("min_quantity")?,
    })
}

/// `1 / step` when it is a whole number, as `100_000_000` for 0.00000001.
fn units_per_step(step: f64) -> Option<f64> {
    let units = 1.0 / step;
    let whole = units.round();
    (step > 0.0 && whole >= 1.0 && (units - whole).abs() <= whole * 1e-9).then_some(whole)
}

/// A field written as a decimal string, as a chain integer too wide for a
/// JSON number is; `None` when absent.
fn decimal(definition: &Value, field: &str) -> Result<Option<f64>> {
    match &definition[field] {
        Value::Null => Ok(None),
        Value::String(text) => text
            .parse::<u128>()
            .map(|value| Some(value as f64))
            .with_context(|| format!("{field} {text:?} is not a whole number")),
        other => anyhow::bail!("{field} {other} is not a decimal string"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::replay::recorded_markets::write_legacy_market;
    use serde_json::json;
    use std::fs;
    use std::path::PathBuf;

    fn scratch(name: &str) -> PathBuf {
        let root = std::env::temp_dir().join(format!("{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        root
    }

    #[test]
    fn a_kuru2_definition_gives_its_size_grid_and_minimum() {
        let definition = json!({
            "size_precision": "100000000",
            "quote_decimals": 6,
            "min_quote_notional": "10000000",
        });
        assert_eq!(
            kuru2_rules(&definition).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e8),
                min_notional: Some(10.0),
                min_quantity: None,
            }
        );
        // Recorded before the definition carried the minimum.
        let older = json!({"size_precision": "10000000000", "quote_decimals": 6});
        assert_eq!(
            kuru2_rules(&older).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e10),
                min_notional: None,
                min_quantity: None,
            }
        );
        assert!(kuru2_rules(&json!({"size_precision": 1})).is_err());
    }

    /// The checked-in recordings: a KURU2 segment's header, written before
    /// the definition carried the minimum, and a Perpl sidecar.
    #[test]
    fn checked_in_recordings_give_their_markets_rules() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        assert_eq!(
            recorded_size_rules(&root, "KURU2.MONUSDC").unwrap(),
            Some(RecordedSizeRules {
                size_units: Some(1e10),
                min_notional: None,
                min_quantity: None,
            })
        );
        assert_eq!(
            recorded_size_rules(&root, "PERPL.MONAUSDP").unwrap(),
            Some(RecordedSizeRules {
                size_units: Some(1.0),
                min_notional: None,
                min_quantity: None,
            })
        );
    }

    #[test]
    fn kuru_crystal_and_hellotrade_definitions_give_their_limits() {
        // Kuru: 1e10 raw units per MON, and a minimum of 12,500 raw units.
        assert_eq!(
            kuru_rules(&json!({"size_precision": "10000000000", "min_size": "12500"})).unwrap(),
            RecordedSizeRules {
                size_units: Some(1e10),
                min_notional: None,
                min_quantity: Some(0.00000125),
            }
        );
        // Crystal: 5,000,000 quote atoms at six decimals is 5 USDC.
        assert_eq!(
            crystal_rules(&json!({"quote_decimals": 6, "min_size": "5000000"})).unwrap(),
            RecordedSizeRules {
                size_units: None,
                min_notional: Some(5.0),
                min_quantity: None,
            }
        );
        // HelloTrade: steps and minimum of 0.00000001.
        assert_eq!(
            hellotrade_rules(&json!({
                "quantity_increment": "0.00000001",
                "min_quantity": "0.00000001",
            }))
            .unwrap(),
            RecordedSizeRules {
                size_units: Some(1e8),
                min_notional: None,
                min_quantity: Some(0.00000001),
            }
        );
        // Recorded before the limits were written.
        for rules in [
            kuru_rules(&json!({"size_precision": "10000000000"})).unwrap(),
            crystal_rules(&json!({"quote_decimals": 6})).unwrap(),
            hellotrade_rules(&json!({})).unwrap(),
        ] {
            assert_eq!(rules.min_notional.or(rules.min_quantity), None);
        }
        assert!(hellotrade_rules(&json!({"quantity_increment": "0.3"})).is_err());
    }

    /// Every checked-in recording of these venues reads, though it predates
    /// their limits.
    #[test]
    fn checked_in_kuru_crystal_and_hellotrade_recordings_read() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/market_data");
        for instrument in ["KURU1.MONUSDC", "CRYSTAL.MONUSDC", "HELLOTRADE.BTCUSDCP"] {
            let rules = recorded_size_rules(&root, instrument).unwrap();
            eprintln!("{instrument}: {rules:?}");
            assert!(rules.is_some(), "{instrument} has no recording");
        }
    }

    #[test]
    fn a_perpl_sidecar_gives_its_lot_size() {
        let root = scratch("perpl_size_rules");
        let stream = root.join("perpl/order_events");
        write_legacy_market(
            &stream.join("10"),
            "perpl",
            "PERPL.MONAUSDP",
            json!({"id": 10, "price_decimals": 6, "size_decimals": 0, "symbol": "MONAUSDP"}),
            json!({}),
        );
        write_legacy_market(
            &stream.join("1"),
            "perpl",
            "PERPL.BTCAUSDP",
            json!({"id": 1, "price_decimals": 1, "size_decimals": 5, "symbol": "BTCAUSDP"}),
            json!({}),
        );
        let rules = |instrument| recorded_size_rules(&root, instrument).unwrap();
        assert_eq!(
            rules("PERPL.MONAUSDP"),
            Some(RecordedSizeRules {
                size_units: Some(1.0),
                min_notional: None,
                min_quantity: None,
            })
        );
        assert_eq!(rules("PERPL.BTCAUSDP").unwrap().size_units, Some(1e5));
        // No recording, or a venue whose recordings carry no rules.
        assert_eq!(rules("PERPL.SOLAUSDP"), None);
        assert_eq!(rules("COINBASE.BTCUSD"), None);
    }
}
