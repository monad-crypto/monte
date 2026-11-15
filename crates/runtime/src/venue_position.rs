//! The position a perpetual account already holds when a strategy starts.
//!
//! A strategy counts its position from its own fills, so a restart would
//! otherwise forget what the last run left on: it would quote as if flat while
//! the account is long or short, and its position limits and skew would act
//! on the wrong number. Every perpetual venue therefore reads the account's
//! position once its startup cancels have left nothing resting, so no fill can
//! move it before the first quote, and the strategy starts from it.
//!
//! The read is the wallet telemetry's, so the strategy starts from the same
//! position the dashboard shows. Spot venues start from the strategy config
//! as before: a spot account's token balances are not a position.

use crate::wallet_telemetry::balance_reader;
use algo_mm_config::{RuntimeConfig, VenueConfig};
use algo_mm_venues::{strategy_key, wallet_balances::WalletBalance};

/// `config` with the strategy starting from the account's position in the
/// venue's instrument, or unchanged on a spot venue.
pub fn with_venue_position(config: &RuntimeConfig) -> Result<RuntimeConfig, String> {
    if !matches!(
        config.venue,
        VenueConfig::Perpl(_) | VenueConfig::HelloTrade(_)
    ) {
        return Ok(config.clone());
    }
    let address = strategy_key::from_env().and_then(|key| strategy_key::address(&key))?;
    let balances = balance_reader(config, address)?
        .read()
        .map_err(|error| format!("cannot read the account's position: {error}"))?;
    let position = position(&balances)?;
    starting_from(config, position)
}

/// The signed position the wallet telemetry reports.
fn position(balances: &[WalletBalance]) -> Result<f64, String> {
    let balance = balances
        .iter()
        .find(|balance| balance.kind == "position")
        .ok_or("the account read reports no position")?;
    balance
        .amount
        .parse::<f64>()
        .ok()
        .filter(|position| position.is_finite())
        .ok_or_else(|| format!("the account reports an invalid position {}", balance.amount))
}

/// `config` with its strategy starting at `position` in the venue's
/// instrument. The venue's position replaces any the strategy config sets for
/// that instrument: a configured starting position describes a simulation,
/// and live, only the account knows what is on.
fn starting_from(config: &RuntimeConfig, position: f64) -> Result<RuntimeConfig, String> {
    let instrument = config
        .venue
        .instrument()
        .ok_or("the venue names no instrument")?
        .clone();
    let mut config = config.clone();
    let strategy = &mut config.strategy;
    let configured = strategy
        .starting_positions
        .remove(&instrument)
        .or(strategy.starting_position.take())
        .unwrap_or(0.0);
    if configured != position {
        eprintln!(
            "{instrument}: starting from the account's position {position}, not the \
             strategy config's {configured}"
        );
    }
    strategy.starting_positions.insert(instrument, position);
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_core::InstrumentId;
    use std::collections::BTreeMap;

    fn config(starting: &str) -> RuntimeConfig {
        RuntimeConfig::from_json(&format!(
            r#"{{
              "strategy_id": "Strategy:test",
              "venue": {{"type": "HelloTrade", "instrument": "HELLOTRADE.BTCUSDCP",
                         "tick_size": 0.1, "native_id": "BTC", "leverage": 5}},
              "strategy": {{
                "actors": [{{"id": "Quoter:q", "type": "Quoter", "valuation": "Midpoint:fair",
                             "instrument": "HELLOTRADE.BTCUSDCP", "quantity": 0.001,
                             "iterations_widen": 2, "iterations_max": 4, "baseline_edge_bps": 2,
                             "prop_skew_entry": 0.3, "prop_skew_exit": 0.15,
                             "prop_maintain": 0.5}}],
                "signals": [{{"id": "Midpoint:fair", "type": "Midpoint",
                              "instrument": "COINBASE.BTCUSD"}}],
                {starting}
                "pnl_monitor_params": {{"drawdown_reduce": 500, "drawdown_shutdown": 1500}}
              }}
            }}"#
        ))
        .unwrap()
    }

    fn balances(position: &str) -> Vec<WalletBalance> {
        [
            ("USDC", "200.78", "deposited collateral"),
            ("BTC", position, "position"),
        ]
        .into_iter()
        .map(|(asset, amount, kind)| WalletBalance {
            asset: asset.into(),
            amount: amount.into(),
            kind: kind.into(),
        })
        .collect()
    }

    fn btc() -> InstrumentId {
        InstrumentId::from("HELLOTRADE.BTCUSDCP")
    }

    #[test]
    fn reads_the_signed_position_the_telemetry_reports() {
        assert_eq!(position(&balances("-0.00339206")).unwrap(), -0.00339206);
        assert_eq!(position(&balances("0")).unwrap(), 0.0);
        assert!(position(&balances("NaN")).is_err());
        assert!(position(&balances("")).is_err());
        assert!(position(&balances("1")[..1]).is_err());
    }

    #[test]
    fn the_strategy_starts_from_the_account_position() {
        let config = starting_from(&config(""), -0.00339206).unwrap();
        assert_eq!(
            config.strategy.starting_positions,
            BTreeMap::from([(btc(), -0.00339206)])
        );
        let engine = crate::build_strategy_engine_with_prod_strategy_id(
            &config,
            &algo_mm_signals::SignalRegistry::with_builtins(),
            4,
        )
        .unwrap();
        assert_eq!(engine.strategy.position_for_instrument(&btc()), -0.00339206);
        assert_eq!(
            engine.strategy.starting_positions_by_instrument(),
            &BTreeMap::from([(btc(), -0.00339206)])
        );
    }

    #[test]
    fn the_account_position_replaces_a_configured_one() {
        for starting in [
            r#""starting_position": 0.002,"#,
            r#""starting_positions": {"HELLOTRADE.BTCUSDCP": 0.002},"#,
        ] {
            let config = starting_from(&config(starting), -0.001).unwrap();
            assert_eq!(config.strategy.starting_position, None);
            assert_eq!(
                config.strategy.starting_positions,
                BTreeMap::from([(btc(), -0.001)])
            );
        }
    }

    #[test]
    fn positions_in_other_instruments_are_kept() {
        let config = starting_from(
            &config(r#""starting_positions": {"COINBASE.BTCUSD": 1.5},"#),
            0.0,
        )
        .unwrap();
        assert_eq!(
            config.strategy.starting_positions,
            BTreeMap::from([(InstrumentId::from("COINBASE.BTCUSD"), 1.5), (btc(), 0.0)])
        );
    }
}
