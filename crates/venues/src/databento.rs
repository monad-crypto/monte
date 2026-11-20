//! Databento market definitions: the instrument ID every installation gives
//! a Databento raw symbol, and what reading its recording needs.
//!
//! A host names the markets it wants by raw symbol, `SPY`, within the dataset
//! the recorder subscribes (`DATABENTO_DATASET`). The naming rule: the raw
//! symbol uppercased, keeping only ASCII letters and digits: `SPY` is `SPY`,
//! `BRK.B` is `BRKB`. Every market already recorded is named by it, which a
//! test pins.
//!
//! Unlike the other venues, a definition is not looked up before recording:
//! Databento's only symbol lookup is its keyed historical API. The recorder
//! instead checks every raw symbol against the live session's own symbol
//! mapping, which the gateway sends for each symbol it resolved, and refuses
//! one the gateway could not resolve. See `databento.rs` in `market_data`.
//!
//! Recorders record only US equity datasets ([`EQUITY_DATASETS`]), whose
//! sizes are shares: base units, so a new symbol needs no instrument metadata
//! entry. A futures or options dataset would size in contracts, which replay
//! would need a multiplier for, so a dataset outside the list is refused.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// The instrument ID prefix.
pub const VENUE: &str = "DATABENTO";
/// The dataset recorders subscribe when `DATABENTO_DATASET` is unset.
pub const DEFAULT_DATASET: &str = "EQUS.MINI";
/// Bumped when [`MarketDefinition`] changes shape.
pub const DEFINITION_SCHEMA_VERSION: u32 = 1;
/// The US equity datasets a recorder may record. Only the one recorded today:
/// add another after checking against Databento's catalogue that it is a US
/// equity dataset, whose sizes are shares.
pub const EQUITY_DATASETS: &[&str] = &["EQUS.MINI"];

/// What reading one Databento symbol's recording needs. Recorders write it
/// into each segment's header. Prices are recorded as Databento decodes them,
/// in US dollars per share, and sizes in shares.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDefinition {
    pub schema_version: u32,
    /// `DATABENTO.<symbol>`.
    pub instrument: String,
    /// The symbol subscribed with `stype_in` `raw_symbol`, `SPY`.
    pub raw_symbol: String,
    /// The dataset it was recorded from, `EQUS.MINI`.
    pub dataset: String,
    /// Always `equity`: see [`EQUITY_DATASETS`].
    pub kind: String,
    /// The share, as the raw symbol names it, and its quote currency, `USD`.
    pub base: String,
    pub quote: String,
}

impl MarketDefinition {
    /// The part of the instrument ID after the first dot: `SPY`.
    pub fn symbol(&self) -> &str {
        self.instrument
            .split_once('.')
            .map_or(self.instrument.as_str(), |(_, symbol)| symbol)
    }
}

/// The definitions of `raw_symbols` in `dataset`, in order. Refuses a
/// dataset outside [`EQUITY_DATASETS`] and two symbols given one name.
pub fn define(raw_symbols: &[String], dataset: &str) -> Result<Vec<MarketDefinition>, String> {
    if !EQUITY_DATASETS.contains(&dataset) {
        return Err(format!(
            "Databento dataset {dataset} is not a US equity dataset the recorder records: \
             one of {}",
            EQUITY_DATASETS.join(", ")
        ));
    }
    let mut names = BTreeMap::new();
    raw_symbols
        .iter()
        .map(|raw_symbol| {
            let symbol = crate::market_rest::symbol_part("Databento", raw_symbol)?;
            let instrument = format!("{VENUE}.{symbol}");
            if let Some(other) = names.insert(instrument.clone(), raw_symbol.clone()) {
                return Err(format!(
                    "Databento symbols {other} and {raw_symbol} would both be {instrument}"
                ));
            }
            Ok(MarketDefinition {
                schema_version: DEFINITION_SCHEMA_VERSION,
                instrument,
                raw_symbol: raw_symbol.clone(),
                dataset: dataset.to_owned(),
                kind: "equity".to_owned(),
                base: raw_symbol.clone(),
                quote: "USD".to_owned(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn instruments(raw_symbols: &[&str]) -> Result<Vec<String>, String> {
        let raw: Vec<String> = raw_symbols.iter().map(|s| (*s).to_owned()).collect();
        Ok(define(&raw, DEFAULT_DATASET)?
            .into_iter()
            .map(|definition| definition.instrument)
            .collect())
    }

    /// Every market recorded before definitions existed keeps its name. All
    /// were recorded from [`DEFAULT_DATASET`].
    #[test]
    fn markets_recorded_before_the_rule_keep_their_names() {
        for (raw_symbol, instrument) in [
            ("SPY", "DATABENTO.SPY"),
            ("QQQ", "DATABENTO.QQQ"),
            ("EWY", "DATABENTO.EWY"),
            ("SMH", "DATABENTO.SMH"),
            ("SGOV", "DATABENTO.SGOV"),
            ("NVDA", "DATABENTO.NVDA"),
            ("TSLA", "DATABENTO.TSLA"),
            ("ANT", "DATABENTO.ANT"),
        ] {
            assert_eq!(
                instruments(&[raw_symbol]).unwrap(),
                vec![instrument.to_owned()],
                "{raw_symbol}"
            );
        }
    }

    #[test]
    fn a_definition_records_the_symbol_and_dataset() {
        let definition = define(&["BRK.B".to_owned()], "EQUS.MINI")
            .unwrap()
            .remove(0);
        assert_eq!(
            definition,
            MarketDefinition {
                schema_version: 1,
                instrument: "DATABENTO.BRKB".to_owned(),
                raw_symbol: "BRK.B".to_owned(),
                dataset: "EQUS.MINI".to_owned(),
                kind: "equity".to_owned(),
                base: "BRK.B".to_owned(),
                quote: "USD".to_owned(),
            }
        );
        assert_eq!(definition.symbol(), "BRKB");
        let json = serde_json::to_string(&definition).unwrap();
        assert_eq!(
            serde_json::from_str::<MarketDefinition>(&json).unwrap(),
            definition
        );
    }

    #[test]
    fn two_symbols_given_one_name_are_refused() {
        let error = instruments(&["BRK.B", "BRKB"]).unwrap_err();
        assert!(error.contains("would both be DATABENTO.BRKB"), "{error}");
        assert!(instruments(&["."]).is_err());
    }

    /// A futures dataset sizes in contracts, which replay has no multiplier
    /// for.
    #[test]
    fn a_dataset_outside_the_equity_datasets_is_refused() {
        let error = define(&["ESZ5".to_owned()], "GLBX.MDP3").unwrap_err();
        assert!(error.contains("not a US equity dataset"), "{error}");
    }
}
