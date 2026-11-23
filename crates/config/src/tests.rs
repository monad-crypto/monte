use super::*;
use std::collections::BTreeSet;

const VALID_STRATEGY: &str = r#"
    {
      "actors": [
        {
          "id": "Quoter:q1",
          "type": "Quoter",
          "valuation": "LinearCombination:fair",
          "instrument": "KURU2.MONUSDC",
          "quantity": 1000,
          "iterations_widen": 50,
          "iterations_max": 100,
          "prop_skew_entry_widen": 0,
          "baseline_edge_bps": 2,
          "prop_skew_entry": 0.5,
          "prop_skew_exit": 0.25,
          "prop_maintain": 0.3
        },
        {
          "id": "Aggressor:a1",
          "type": "Aggressor",
          "valuation": "LinearCombination:fair",
          "instrument": "KURU2.MONUSDC",
          "quantity": 1000,
          "iterations_max": 100,
          "baseline_edge_bps": 1,
          "prop_skew_entry": 0.3,
          "prop_skew_exit": 0.15
        }
      ],
      "signals": [
        {
          "id": "PriceForSize:coinbase",
          "type": "PriceForSize",
          "instrument": "COINBASE.MONUSD",
          "target_qty": 10000
        },
        {
          "id": "Midpoint:okx",
          "type": "Midpoint",
          "instrument": "OKX.MONUSDT"
        },
        {
          "id": "LinearCombination:fair",
          "type": "LinearCombination",
          "weights": [0.8, 0.2],
          "signals": ["PriceForSize:coinbase", "Midpoint:okx"]
        }
      ],
      "feeds": [
        {
          "instrument": "COINBASE.MONUSD"
        },
        {
          "instrument": "KURU2.MONUSDC"
        },
        {
          "instrument": "OKX.MONUSDT"
        }
      ],
      "pnl_monitor_params": {
        "drawdown_reduce": 500,
        "drawdown_shutdown": 1500
      },
      "max_short_position": 500000
    }
    "#;

#[test]
fn parses_valid_strategy_json() {
    let config = StrategyConfig::from_json(VALID_STRATEGY).unwrap();

    assert_eq!(config.actors.len(), 2);
    assert_eq!(config.signals.len(), 3);
    assert_eq!(config.pnl_mark_signal, None);
    assert_eq!(config.feeds.len(), 3);
    assert_eq!(
        config.signals[2].dependencies(),
        BTreeSet::from([
            SignalId::from("Midpoint:okx"),
            SignalId::from("PriceForSize:coinbase")
        ])
    );
}

#[test]
fn rejects_a_negative_max_book_depth_bps() {
    let json = VALID_STRATEGY.replace(
        "      \"pnl_monitor_params\": {",
        "      \"feed_settings\": {\"COINBASE.MONUSD\": {\"max_book_depth_bps\": -1}},\n      \"pnl_monitor_params\": {",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "feed_settings.COINBASE.MONUSD.max_book_depth_bps: must be a non-negative number",
    );
}

#[test]
fn rejects_a_feed_setting_for_an_instrument_with_no_feed() {
    let json = VALID_STRATEGY.replace(
        "      \"pnl_monitor_params\": {",
        "      \"feed_settings\": {\"BINANCE.NOPE\": {\"max_book_depth_bps\": 200}},\n      \"pnl_monitor_params\": {",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "feed_settings.BINANCE.NOPE: names an instrument with no feed",
    );
}

#[test]
fn parses_feed_settings_with_zero_for_every_level() {
    let json = VALID_STRATEGY.replace(
        "      \"pnl_monitor_params\": {",
        "      \"feed_settings\": {\"COINBASE.MONUSD\": {\"max_book_depth_bps\": 0}},\n      \"pnl_monitor_params\": {",
    );

    let config = StrategyConfig::from_json(&json).expect("valid");

    assert_eq!(
        config.feed_settings[&InstrumentId::from("COINBASE.MONUSD")].max_book_depth_bps,
        Some(0.0)
    );
}

/// Strategy files written before the glossary rename use `pnl_valuation` and
/// `pnl_valuation_resume_delay_seconds`. They read the same as the new names
/// until they are regenerated.
#[test]
fn reads_strategy_files_written_with_the_old_pnl_mark_names() {
    let with = |signal_key: &str, delay_key: &str| {
        VALID_STRATEGY.replace(
            "      \"pnl_monitor_params\": {",
            &format!(
                "      \"{signal_key}\": \"Midpoint:okx\",\n      \"pnl_monitor_params\": {{\n        \"{delay_key}\": 7,"
            ),
        )
    };
    let old =
        StrategyConfig::from_json(&with("pnl_valuation", "pnl_valuation_resume_delay_seconds"))
            .unwrap();
    let new = StrategyConfig::from_json(&with("pnl_mark_signal", "pnl_mark_resume_delay_seconds"))
        .unwrap();

    assert_eq!(old, new);
    assert_eq!(
        old.pnl_mark_signal,
        Some(PnlMarkSignalConfig::single("Midpoint:okx"))
    );
    assert_eq!(
        old.pnl_monitor_params.pnl_mark_resume_delay_seconds,
        Some(7.0)
    );
}

/// An old and a new name for the same setting cannot both be given: one
/// would silently win.
#[test]
fn rejects_an_old_and_a_new_name_for_the_same_setting() {
    let both = VALID_STRATEGY.replace(
        "      \"pnl_monitor_params\": {",
        "      \"pnl_mark_signal\": \"Midpoint:okx\",\n      \"pnl_valuation\": \"PriceForSize:coinbase\",\n      \"pnl_monitor_params\": {",
    );

    assert!(StrategyConfig::from_json(&both).is_err());
}

#[test]
fn parses_global_position_projectors() {
    let json = VALID_STRATEGY
        .replacen(
            "      \"signals\": [",
            r#"      "global_position_projectors": [
        {
          "id": "LinearProjector:mon_bigmon",
          "type": "LinearProjector",
          "instruments": ["KURU2.MONUSDC", "EXCH.BIGMONUSD"],
          "weights": [1, 100]
        }
      ],
      "signals": ["#,
            1,
        )
        .replace(
            "\"prop_maintain\": 0.3",
            r#""prop_maintain": 0.3,
          "global_iterations_widen": 0.5,
          "global_iterations_max": 1,
          "prop_skew_global_entry_widen": 0,
          "prop_skew_global_entry": 1,
          "prop_skew_global_exit": 1,
          "global_position_projector": "LinearProjector:mon_bigmon",
          "global_position_projector_output_index": 0"#,
        );

    let config = StrategyConfig::from_json(&json).unwrap();

    assert_eq!(config.global_position_projectors.len(), 1);
    assert_eq!(
        config.global_position_projectors[0].id.as_deref(),
        Some("LinearProjector:mon_bigmon")
    );
    assert_eq!(
        config.actors[0].fields().global_position_projector,
        Some("LinearProjector:mon_bigmon")
    );
}

#[test]
fn rejects_actor_global_position_params_without_projector() {
    let json = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        r#""prop_maintain": 0.3,
          "global_iterations_widen": 0.5,
          "global_iterations_max": 1,
          "prop_skew_global_entry_widen": 0,
          "prop_skew_global_entry": 1,
          "prop_skew_global_exit": 1,
          "global_position_projector_output_index": 0"#,
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "global position params require global_position_projector",
    );
}

#[test]
fn rejects_linear_projector_with_mismatched_weights() {
    let json = VALID_STRATEGY.replacen(
        "      \"signals\": [",
        r#"      "global_position_projectors": [
        {
          "id": "LinearProjector:bad",
          "type": "LinearProjector",
          "instruments": ["KURU2.MONUSDC", "EXCH.BIGMONUSD"],
          "weights": [1]
        }
      ],
      "signals": ["#,
        1,
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "instruments and weights must have the same length",
    );
}

#[test]
fn rejects_unknown_strategy_pnl_mark_signal() {
    let json = VALID_STRATEGY.replace(
        "      \"pnl_monitor_params\": {",
        "      \"pnl_mark_signal\": \"Midpoint:missing\",\n      \"pnl_monitor_params\": {",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "unknown PnL mark signal Midpoint:missing",
    );
}

#[test]
fn parses_valid_strategy_run_json() {
    let json = format!(
        r#"{{
              "strategy": {VALID_STRATEGY},
              "init_ts": "2026-06-03T09:00:00 GMT",
              "start_ts": "2026-06-03T09:49:48 GMT",
              "end_ts": "2026-06-03T09:49:58 GMT"
            }}"#
    );

    let config = StrategyRunConfig::from_json(&json).unwrap();

    assert_eq!(
        config.init_ts.as_ref().and_then(Value::as_str),
        Some("2026-06-03T09:00:00 GMT")
    );
    assert_eq!(config.start_ts.as_str(), Some("2026-06-03T09:49:48 GMT"));
    assert_eq!(config.end_ts.as_str(), Some("2026-06-03T09:49:58 GMT"));
    assert_eq!(config.strategy.actors.len(), 2);
    assert_eq!(config.strategy.signals.len(), 3);
    assert_eq!(config.strategy.feeds.len(), 3);
}

/// KURU1 is retired: a config naming it, by either name, fails to load
/// rather than trade it.
#[test]
fn rejects_the_retired_kuru1_venue() {
    for venue_type in ["Kuru1", "Kuru"] {
        let json = valid_runtime_json().replace(
            "\"type\": \"Kuru2\"",
            &format!("\"type\": \"{venue_type}\""),
        );
        let error = RuntimeConfig::from_json(&json).unwrap_err().to_string();
        assert!(
            error.contains(&format!("venue type {venue_type} is retired")),
            "{error}"
        );
    }
}

/// Live on-chain feeds follow finalized blocks unless a runtime opts in to
/// proposed ones; a misspelling must not quietly fall back.
#[test]
fn onchain_blocks_default_to_finalized_and_accept_proposed() {
    let config = RuntimeConfig::from_json(&valid_runtime_json()).unwrap();
    assert_eq!(config.onchain_blocks, OnchainBlocks::Finalized);
    assert_eq!(config.onchain_blocks.channel(), "default");

    let mut json: Value = serde_json::from_str(&valid_runtime_json()).unwrap();
    json["onchain_blocks"] = Value::from("proposed");
    let config = RuntimeConfig::from_json(&json.to_string()).unwrap();
    assert_eq!(config.onchain_blocks, OnchainBlocks::Proposed);
    assert_eq!(config.onchain_blocks.channel(), "proposed");

    json["onchain_blocks"] = Value::from("propsed");
    assert!(RuntimeConfig::from_json(&json.to_string()).is_err());
}

#[test]
fn parses_valid_runtime_json() {
    let config = RuntimeConfig::from_json(&valid_runtime_json()).unwrap();

    assert_eq!(config.strategy_id, Some(StrategyId::from("Strategy:test")));
    assert_eq!(
        config.strategy.pnl_mark_signal,
        Some(PnlMarkSignalConfig::single("LinearCombination:fair"))
    );
    assert_eq!(config.venue.venue_type(), "Kuru2");
    let venue = config.venue.as_kuru2().unwrap();
    assert_eq!(venue.instrument, Some(InstrumentId::from("KURU2.MONUSDC")));
    assert_eq!(venue.tick_size, Some(0.01));
    assert_eq!(venue.market_address.as_deref(), Some("0xmarket"));
    assert_eq!(
        venue.params.get("order_entry"),
        Some(&Value::from("direct"))
    );
    assert_eq!(config.post_trade.unwrap().async_queue_capacity, Some(4096));
}

#[test]
fn rejects_post_trade_output_paths() {
    for key in ["jsonl_path", "actions_csv_path", "responses_csv_path"] {
        let json = valid_runtime_json().replace(
            "\"async_queue_capacity\": 4096",
            &format!("\"async_queue_capacity\": 4096, \"{key}\": \"logs/out\""),
        );
        let error = RuntimeConfig::from_json(&json).unwrap_err().to_string();
        assert!(
            error.contains(&format!("post_trade.{key}")) && error.contains("--output-dir"),
            "{key}: {error}"
        );
    }
}

#[test]
fn max_feed_silence_seconds_names_a_feed_and_a_positive_limit() {
    let with = |overrides: &str| {
        valid_runtime_json().replace(
            "\n  \"post_trade\": {",
            &format!("\n  \"max_feed_silence_seconds\": {overrides},\n  \"post_trade\": {{"),
        )
    };
    let config = RuntimeConfig::from_json(&with(r#"{"COINBASE.MONUSD": 45}"#)).unwrap();
    assert_eq!(
        config.max_feed_silence_seconds[&InstrumentId::from("COINBASE.MONUSD")],
        45.0
    );
    assert!(
        RuntimeConfig::from_json(&valid_runtime_json())
            .unwrap()
            .max_feed_silence_seconds
            .is_empty()
    );
    assert_validation_message_contains(
        RuntimeConfig::from_json(&with(r#"{"BINANCE.NOPE": 45}"#)),
        "max_feed_silence_seconds.BINANCE.NOPE: names an instrument with no feed",
    );
    assert_validation_message_contains(
        RuntimeConfig::from_json(&with(r#"{"COINBASE.MONUSD": 0}"#)),
        "max_feed_silence_seconds.COINBASE.MONUSD: must be a positive number of seconds",
    );
    // A huge limit, as if to turn the check off, would overflow the live
    // loop's wake-up deadline.
    assert_validation_message_contains(
        RuntimeConfig::from_json(&with(r#"{"COINBASE.MONUSD": 1e12}"#)),
        "max_feed_silence_seconds.COINBASE.MONUSD: must be a positive number of seconds, at most 86400",
    );
}

#[test]
fn parses_kuru_order_limits() {
    let json = valid_runtime_json().replace(
        r#"  "venue": {
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.01,
    "market_address": "0xmarket",
    "order_entry": "direct"
  },"#,
        r#"  "venue": {
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.01,
    "market_address": "0xmarket",
    "order_entry": "direct",
    "max_order_quantity": 0.05,
    "max_order_quote_notional": 250
  },"#,
    );

    let config = RuntimeConfig::from_json(&json).unwrap();
    let venue = config.venue.as_kuru2().unwrap();

    assert_eq!(
        venue
            .params
            .get("max_order_quantity")
            .and_then(Value::as_f64),
        Some(0.05)
    );
    assert_eq!(
        venue
            .params
            .get("max_order_quote_notional")
            .and_then(Value::as_f64),
        Some(250.0)
    );
}

#[test]
fn rejects_non_positive_kuru_order_limit() {
    let json = valid_runtime_json().replace(
        r#"  "venue": {
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.01,
    "market_address": "0xmarket",
    "order_entry": "direct"
  },"#,
        r#"  "venue": {
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.01,
    "market_address": "0xmarket",
    "order_entry": "direct",
    "max_order_quantity": 0
  },"#,
    );

    assert_validation_message_contains(
        RuntimeConfig::from_json(&json),
        "venue.max_order_quantity: must be positive",
    );
}

/// Order behavior a Kuru venue does not take as a venue field says where it
/// belongs instead.
#[test]
fn rejects_kuru_venue_order_behavior_fields() {
    for (field, message) in [
        (
            "limit_post_only",
            "venue.limit_post_only: post-only behavior belongs on Quoter.post_only",
        ),
        (
            "ioc_fill_or_kill",
            "venue.ioc_fill_or_kill: Kuru IOC orders always allow partial fills",
        ),
        (
            "ioc_use_margin",
            "venue.ioc_use_margin: Kuru IOC orders always use spot mode",
        ),
    ] {
        let json = valid_runtime_json().replace(
            "\"order_entry\": \"direct\"",
            &format!("\"order_entry\": \"direct\", \"{field}\": true"),
        );

        assert_validation_message_contains(RuntimeConfig::from_json(&json), message);
    }
}

#[test]
fn rejects_runtime_without_strategy_id() {
    let json = valid_runtime_json().replace("  \"strategy_id\": \"Strategy:test\",\n", "");

    assert_validation_message_contains(RuntimeConfig::from_json(&json), "strategy_id");
}

#[test]
fn rejects_runtime_without_venue_tick_size() {
    let json = valid_runtime_json().replace("    \"tick_size\": 0.01,\n", "");

    assert_validation_message_contains(
        RuntimeConfig::from_json(&json),
        "venue.tick_size: missing numeric field",
    );
}

#[test]
fn rejects_unknown_venue_type() {
    let json = valid_runtime_json().replace("\"type\": \"Kuru2\"", "\"type\": \"OtherVenue\"");

    assert_json_error_contains(RuntimeConfig::from_json(&json), "OtherVenue");
}

#[test]
fn rejects_top_level_runtime_pnl_mark_signal() {
    let json = valid_runtime_json().replace(
        "  \"venue\": {\n",
        "  \"pnl_mark_signal\": \"LinearCombination:fair\",\n  \"venue\": {\n",
    );

    assert_json_error_contains(
        RuntimeConfig::from_json(&json),
        "unknown field `pnl_mark_signal`",
    );
}

#[test]
fn rejects_runtime_actor_instrument_that_does_not_match_single_venue() {
    let strategy = VALID_STRATEGY.replacen(
        "\"instrument\": \"KURU2.MONUSDC\",\n          \"quantity\": 1000",
        "\"instrument\": \"KURU2.OTHER\",\n          \"quantity\": 1000",
        1,
    );
    let json = valid_runtime_json_with_strategy(&strategy);

    assert_validation_message_contains(
        RuntimeConfig::from_json(&json),
        "actor instrument KURU2.OTHER does not match venue instrument KURU2.MONUSDC",
    );
}

#[test]
fn rejects_duplicate_signal_ids() {
    let json = VALID_STRATEGY.replace("Midpoint:okx", "PriceForSize:coinbase");

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "duplicate signal id PriceForSize:coinbase",
    );
}

#[test]
fn rejects_unknown_signal_dependency() {
    let json = VALID_STRATEGY.replace(
        "\"signals\": [\"PriceForSize:coinbase\", \"Midpoint:okx\"]",
        "\"signals\": [\"PriceForSize:coinbase\", \"Midpoint:missing\"]",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "unknown signal dependency Midpoint:missing",
    );
}

#[test]
fn rejects_signal_dependency_cycles() {
    let json = r#"
        {
          "actors": [
            {
              "id": "Quoter:q1",
              "type": "Quoter",
              "valuation": "LinearCombination:a",
              "instrument": "KURU2.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "prop_skew_entry_widen": 0,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            {
              "id": "LinearCombination:a",
              "type": "LinearCombination",
              "signals": ["LinearCombination:b"]
            },
            {
              "id": "LinearCombination:b",
              "type": "LinearCombination",
              "signals": ["LinearCombination:a"]
            }
          ],
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500
          }
        }
        "#;

    assert_validation_message_contains(
        StrategyConfig::from_json(json),
        "signal dependency cycle detected",
    );
}

#[test]
fn rejects_actor_with_unknown_valuation_signal() {
    let json = VALID_STRATEGY.replace(
        "\"valuation\": \"LinearCombination:fair\"",
        "\"valuation\": \"LinearCombination:missing\"",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "unknown valuation signal LinearCombination:missing",
    );
}

#[test]
fn parses_quoter_side_valuations() {
    let json = VALID_STRATEGY.replacen(
        "\"valuation\": \"LinearCombination:fair\",",
        "\"valuation\": \"LinearCombination:fair\", \"bid_valuation\": \"Midpoint:okx\", \"ask_valuation\": \"PriceForSize:coinbase\",",
        1,
    );
    let config = StrategyConfig::from_json(&json).unwrap();

    assert_eq!(
        config.actors[0].fields().bid_valuation,
        Some(&SignalId::from("Midpoint:okx"))
    );
    assert_eq!(
        config.actors[0].fields().ask_valuation,
        Some(&SignalId::from("PriceForSize:coinbase"))
    );
    assert_eq!(config.actors[1].fields().bid_valuation, None);
}

#[test]
fn rejects_quoter_side_valuation_with_unknown_signal() {
    let json = VALID_STRATEGY.replacen(
        "\"valuation\": \"LinearCombination:fair\",",
        "\"valuation\": \"LinearCombination:fair\", \"ask_valuation\": \"Midpoint:missing\",",
        1,
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "unknown valuation signal Midpoint:missing",
    );
}

#[test]
fn rejects_side_valuations_on_an_aggressor() {
    let json = VALID_STRATEGY.replace(
        "\"type\": \"Aggressor\",",
        "\"type\": \"Aggressor\", \"bid_valuation\": \"Midpoint:okx\",",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "only a Quoter takes bid_valuation",
    );
}

#[test]
fn rejects_invalid_drawdown_ordering() {
    let json = VALID_STRATEGY.replace("\"drawdown_reduce\": 500", "\"drawdown_reduce\": 2000");

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "drawdown_reduce must be less than or equal to drawdown_shutdown",
    );
}

#[test]
fn rejects_negative_pnl_mark_resume_delay_seconds() {
    let json = VALID_STRATEGY.replace(
        "\"drawdown_shutdown\": 1500",
        "\"drawdown_shutdown\": 1500,\n        \"pnl_mark_resume_delay_seconds\": -1",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "pnl_monitor_params.pnl_mark_resume_delay_seconds: must be non-negative",
    );
}

#[test]
fn parses_strategy_max_short_position() {
    let config = StrategyConfig::from_json(VALID_STRATEGY).unwrap();

    assert_eq!(config.max_short_position, Some(500_000.0));
    assert!(!config.names_removed_starting_position());
}

fn strategy_with(field: &str) -> String {
    VALID_STRATEGY.replace(
        "\"max_short_position\": 500000",
        &format!("\"max_short_position\": 500000,\n      {field}"),
    )
}

#[test]
fn a_removed_starting_position_of_zero_still_loads() {
    for field in [
        r#""starting_position": 0"#,
        r#""starting_positions": {"KURU2.MONUSDC": 0}"#,
    ] {
        let config = StrategyConfig::from_json(&strategy_with(field)).unwrap();
        assert!(config.names_removed_starting_position(), "{field}");
    }
}

#[test]
fn a_removed_starting_position_other_than_zero_is_rejected() {
    assert_validation_message_contains(
        StrategyConfig::from_json(&strategy_with(r#""starting_position": -500"#)),
        "starting_position: was removed from the strategy config",
    );
    assert_validation_message_contains(
        StrategyConfig::from_json(&strategy_with(
            r#""starting_positions": {"KURU2.MONUSDC": 0, "OKX.MONUSDT": 2}"#,
        )),
        "starting_positions.OKX.MONUSDT: was removed from the strategy config",
    );
}

#[test]
fn rejects_negative_max_short_position() {
    let json = VALID_STRATEGY.replace(
        "\"max_short_position\": 500000",
        "\"max_short_position\": -1",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "max_short_position: must be non-negative",
    );
}

#[test]
fn rejects_quoter_without_prop_maintain() {
    let json = VALID_STRATEGY.replace("\"prop_maintain\": 0.3", "\"post_only\": true");

    assert_json_error_contains(
        StrategyConfig::from_json(&json),
        "actors[0] (Quoter:q1): missing field `prop_maintain`",
    );
}

/// Every section of a strategy config rejects a key it does not take,
/// naming the key and where it is: a misspelt optional key would otherwise
/// leave its setting at the default.
#[test]
fn rejects_unknown_keys_naming_the_key_and_section() {
    for (from, to, expected) in [
        (
            "\"max_short_position\": 500000",
            "\"max_short_postion\": 500000",
            "unknown field `max_short_postion`, expected one of",
        ),
        (
            "\"prop_maintain\": 0.3",
            "\"prop_maintain\": 0.3, \"postOnly\": true",
            "actors[0] (Quoter:q1): unknown field `postOnly`, expected one of",
        ),
        (
            "\"prop_skew_exit\": 0.15",
            "\"prop_skew_exit\": 0.15, \"post_only\": true",
            "actors[1] (Aggressor:a1): unknown field `post_only`, expected one of",
        ),
        (
            "\"drawdown_shutdown\": 1500",
            "\"drawdown_shutdown\": 1500, \"drawdown_shutdwon\": 1000",
            "pnl_monitor_params: unknown field `drawdown_shutdwon`, expected one of",
        ),
        (
            "\"drawdown_shutdown\": 1500",
            "\"drawdown_shutdown\": 1500, \"pnl_mark_resume_delay_secs\": 600",
            "pnl_monitor_params: unknown field `pnl_mark_resume_delay_secs`, expected one of",
        ),
    ] {
        assert_eq!(VALID_STRATEGY.matches(from).count(), 1, "{from}");
        assert_json_error_contains(
            StrategyConfig::from_json(&VALID_STRATEGY.replace(from, to)),
            expected,
        );
    }
}

/// A number serde_json writes in exponent form still reads as an f64. With
/// `arbitrary_precision` (on here, as in every binary), serde's
/// `#[serde(tag = "type")]` read `1e-05` as a map and refused it.
#[test]
fn reads_an_exponent_form_number_in_an_actor() {
    let json = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3, \"num_levels\": 3, \"level_spacing\": 1e-05",
    );

    let config = StrategyConfig::from_json(&json).unwrap();

    assert_eq!(
        config.actors[0].as_quoter().unwrap().level_spacing,
        Some(1e-05)
    );
}

/// An Actor's config is picked by its `type`, and each type's struct still
/// rejects keys it does not take.
#[test]
fn each_actor_type_rejects_keys_it_does_not_take() {
    let quoter = r#"{"type": "Quoter", "id": "Quoter:q", "valuation": "Midpoint:m",
        "instrument": "KURU2.MONUSDC", "quantity": 1, "iterations_widen": 1,
        "iterations_max": 1, "baseline_edge_bps": 0, "prop_skew_entry": 0,
        "prop_skew_exit": 0, "prop_maintain": 0"#;
    let parse = |extra: &str| serde_json::from_str::<ActorConfig>(&format!("{quoter}{extra}}}"));

    let ActorConfig::Quoter(config) = parse("").unwrap() else {
        panic!("expected a Quoter");
    };
    assert_eq!(config.price_change_mode, PriceChangeMode::CancelAndSubmit);
    assert_eq!(config.num_levels, 1);
    assert!(!config.post_only);
    assert!(
        parse(r#", "typo": 1"#)
            .unwrap_err()
            .to_string()
            .contains("unknown field `typo`")
    );
    // The Aggressor's struct has no Quoter fields, so the same keys fail
    // there on `prop_maintain`.
    let aggressor = quoter.replace("\"Quoter\",", "\"Aggressor\",");
    assert!(
        serde_json::from_str::<ActorConfig>(&format!("{aggressor}}}"))
            .unwrap_err()
            .to_string()
            .contains("unknown field `prop_maintain`")
    );
}

#[test]
fn rejects_wrongly_typed_and_unknown_type_actors() {
    for (from, to, expected) in [
        (
            "\"quantity\": 1000,\n          \"iterations_widen\"",
            "\"quantity\": \"10\",\n          \"iterations_widen\"",
            "actors[0] (Quoter:q1): invalid type: string \"10\", expected f64",
        ),
        (
            "\"type\": \"Aggressor\"",
            "\"type\": \"Aggresor\"",
            "actors[1] (Aggressor:a1): unknown variant `Aggresor`, expected `Quoter` or `Aggressor`",
        ),
        (
            "\"type\": \"Aggressor\",",
            "",
            "actors[1] (Aggressor:a1): missing field `type`",
        ),
    ] {
        assert_eq!(VALID_STRATEGY.matches(from).count(), 1, "{from}");
        assert_json_error_contains(
            StrategyConfig::from_json(&VALID_STRATEGY.replace(from, to)),
            expected,
        );
    }
}

/// The runtime config embeds the strategy file, and says so in its errors.
#[test]
fn runtime_config_names_the_strategy_in_its_errors() {
    let strategy = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3, \"postOnly\": true",
    );
    let json = format!(r#"{{"venue": {{"type": "Perpl"}}, "strategy": {strategy}}}"#);

    assert_json_error_contains(
        RuntimeConfig::from_json(&json),
        "strategy: actors[0] (Quoter:q1): unknown field `postOnly`",
    );
}

/// `max_position` is gone: a config still using it fails with what replaced
/// it, for a Quoter (`iterations_widen` and `iterations_max`) and an Aggressor
/// (`iterations_max` only).
#[test]
fn rejects_max_position_naming_its_replacement() {
    let json = VALID_STRATEGY.replace(
        "\"iterations_widen\": 50,\n          \"iterations_max\": 100,\n          \"prop_skew_entry_widen\": 0,",
        "\"max_position\": 100000,",
    );
    assert_ne!(json, VALID_STRATEGY);
    let json = json.replace("\"iterations_max\": 100,", "\"max_position\": 100000,");
    let Err(ConfigError::Validation(errors)) = StrategyConfig::from_json(&json) else {
        panic!("expected validation errors");
    };
    let messages: Vec<_> = errors.iter().map(ToString::to_string).collect();
    for expected in [
        "Quoter:q1.max_position: replaced by iterations_widen and iterations_max, in multiples of quantity",
        "Quoter:q1.iterations_max: missing numeric field",
        "Aggressor:a1.max_position: replaced by iterations_max, in multiples of quantity",
        "Aggressor:a1.iterations_max: missing numeric field",
    ] {
        assert!(
            messages.iter().any(|message| message == expected),
            "missing {expected:?} in {messages:#?}"
        );
    }
}

/// A Quoter needs `iterations_max >= iterations_widen > 0` and, if set, a
/// non-negative widen; an Aggressor takes no `iterations_widen` or widen, and,
/// if set, `iterations_max_with_inflights >= iterations_max`, which a Quoter
/// does not take.
#[test]
fn validates_iteration_params() {
    // Equal thresholds and no widen: the old `max_position` behavior.
    let equal = VALID_STRATEGY
        .replace("\"iterations_widen\": 50,", "\"iterations_widen\": 100,")
        .replace("\"prop_skew_entry_widen\": 0,\n", "");
    assert_ne!(equal, VALID_STRATEGY);
    StrategyConfig::from_json(&equal).unwrap();

    const AGGRESSOR_MAX: &str = "\"iterations_max\": 100,\n          \"baseline_edge_bps\": 1,";
    let with_inflights = |value: &str| {
        VALID_STRATEGY.replace(
            AGGRESSOR_MAX,
            &format!("{AGGRESSOR_MAX}\n          \"iterations_max_with_inflights\": {value},"),
        )
    };
    // A buffer above iterations_max, or none.
    StrategyConfig::from_json(&with_inflights("120")).unwrap();
    StrategyConfig::from_json(&with_inflights("100")).unwrap();
    for (value, expected) in [
        (
            "99",
            "Aggressor:a1.iterations_max_with_inflights: must be at least iterations_max",
        ),
        (
            "0",
            "Aggressor:a1.iterations_max_with_inflights: must be positive",
        ),
    ] {
        assert_validation_message_contains(
            StrategyConfig::from_json(&with_inflights(value)),
            expected,
        );
    }

    let cases = [
        (
            "\"iterations_widen\": 50,",
            "\"iterations_widen\": 101,",
            "Quoter:q1.iterations_max: must be at least iterations_widen",
        ),
        (
            "\"iterations_widen\": 50,",
            "\"iterations_widen\": 0,",
            "Quoter:q1.iterations_widen: must be positive",
        ),
        (
            "\"prop_skew_entry_widen\": 0,",
            "\"prop_skew_entry_widen\": -0.1,",
            "Quoter:q1.prop_skew_entry_widen: must be non-negative",
        ),
        (
            "\"iterations_max\": 100,\n          \"baseline_edge_bps\": 1,",
            "\"iterations_max\": 100,\n          \"iterations_widen\": 50,\n          \"baseline_edge_bps\": 1,",
            "Aggressor:a1.iterations_widen: only applies to a Quoter; an Aggressor stops at iterations_max",
        ),
        (
            "\"prop_skew_entry_widen\": 0,",
            "\"prop_skew_entry_widen\": 0,\n          \"iterations_max_with_inflights\": 120,",
            "Quoter:q1.iterations_max_with_inflights: only applies to an Aggressor; a Quoter sends no IOCs",
        ),
        (
            "\"iterations_max\": 100,\n          \"baseline_edge_bps\": 1,",
            "\"iterations_max\": 100,\n          \"global_iterations_max_with_inflights\": 2,\n          \"baseline_edge_bps\": 1,",
            "global position params require global_position_projector",
        ),
        (
            "\"quantity\": 1000,\n          \"iterations_widen\"",
            "\"quantity\": 0,\n          \"iterations_widen\"",
            "Quoter:q1.quantity: must be positive",
        ),
    ];
    for (from, to, expected) in cases {
        assert_eq!(VALID_STRATEGY.matches(from).count(), 1, "{from}");
        assert_validation_message_contains(
            StrategyConfig::from_json(&VALID_STRATEGY.replace(from, to)),
            expected,
        );
    }
}

#[test]
fn rejects_negative_quoter_prop_improve() {
    let json = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3, \"prop_improve\": -0.1",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "Quoter:q1.prop_improve: must be non-negative",
    );
}

#[test]
fn rejects_invalid_quoter_price_change_mode() {
    let json = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3, \"price_change_mode\": \"cancelish\"",
    );

    assert_json_error_contains(
        StrategyConfig::from_json(&json),
        "actors[0] (Quoter:q1): unknown variant `cancelish`, expected one of `cancel_then_submit`, `cancel_and_submit`, `submit-then-cancel`, `submit_then_cancel`, `modify`",
    );
}

#[test]
fn rejects_quoter_levels_without_level_spacing() {
    let json = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3, \"num_levels\": 3",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "Quoter:q1.level_spacing: is required when num_levels is greater than 1",
    );
}

#[test]
fn rejects_quoter_levels_with_modify() {
    let json = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3, \"num_levels\": 3, \"level_spacing\": 0.02, \"price_change_mode\": \"modify\"",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "Quoter:q1.price_change_mode: modify is not supported when num_levels is greater than 1",
    );
}

#[test]
fn rejects_invalid_quoter_num_levels() {
    let json = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3, \"num_levels\": 0",
    );

    assert_validation_message_contains(
        StrategyConfig::from_json(&json),
        "Quoter:q1.num_levels: must be a positive integer",
    );
}

#[test]
fn rejects_invalid_quoter_post_only() {
    let json = VALID_STRATEGY.replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3, \"post_only\": \"yes\"",
    );

    assert_json_error_contains(
        StrategyConfig::from_json(&json),
        "actors[0] (Quoter:q1): invalid type: string \"yes\", expected a boolean",
    );
}

#[test]
fn parses_valid_signal_sampling_json() {
    let json = r#"
        {
          "samplers": [
            {
              "id": "BookSampler:coinbase_bbo",
              "type": "BookSampler",
              "instrument": "COINBASE.MONUSD",
              "bbo_price_only": true,
              "bbo_quantity_only": false,
              "intra_packet": false
            },
            {
              "id": "TradeSampler:coinbase_large_trade",
              "type": "TradeSampler",
              "instrument": "COINBASE.MONUSD",
              "min_quantity": 1000,
              "intra_packet": false
            },
            {
              "id": "ClockSampler:500ms",
              "type": "ClockSampler",
              "interval_ms": 500
            },
            {
              "id": "EOPSignalSampler:coinbase_move",
              "type": "EOPSignalSampler",
              "input_signal": "PriceForSize:coinbase",
              "threshold": "Constant:threshold",
              "mode": "relative"
            }
          ],
          "signals": [
            {
              "id": "PriceForSize:coinbase",
              "type": "PriceForSize",
              "instrument": "COINBASE.MONUSD",
              "target_qty": 1000
            },
            {
              "id": "BookField:kuru_best_bid_price",
              "type": "BookField",
              "instrument": "KURU2.MONUSDC",
              "side": "bid",
              "field": "price",
              "level": 0
            },
            {
              "id": "Constant:threshold",
              "type": "Constant",
              "value": 0.01
            }
          ],
          "feeds": [
            {
              "instrument": "COINBASE.MONUSD"
            }
          ],
          "output_signals": ["BookField:kuru_best_bid_price"],
          "init_ts": 1699999900,
          "start_ts": 1700000000,
          "end_ts": 1700003600,
          "name": "coinbase_mon",
          "output_path": "samples.csv",
          "output_format": "csv"
        }
        "#;

    let config = SignalSamplingConfig::from_json(json).unwrap();

    assert_eq!(config.samplers.len(), 4);
    assert_eq!(
        config.samplers[0].id.as_deref(),
        Some("BookSampler:coinbase_bbo")
    );
    assert_eq!(
        config.signals[0].id,
        Some(SignalId::from("PriceForSize:coinbase"))
    );
    assert_eq!(config.signals.len(), 3);
    assert_eq!(
        config.output_signals,
        vec![SignalId::from("BookField:kuru_best_bid_price")]
    );
    assert_eq!(
        config.init_ts.as_ref().and_then(Value::as_i64),
        Some(1699999900)
    );
    assert_eq!(config.name.as_deref(), Some("coinbase_mon"));
    assert_eq!(config.output_path.as_deref(), Some("samples.csv"));
    assert_eq!(config.output_format.as_deref(), Some("csv"));
}

#[test]
fn parses_valid_signal_sampling_lookahead_json() {
    let json = r#"
        {
          "samplers": [
            {
              "id": "ClockSampler:1s",
              "type": "ClockSampler",
              "interval_ms": 1000
            }
          ],
          "signals": [
            {
              "id": "Midpoint:coinbase",
              "type": "Midpoint",
              "instrument": "COINBASE.MONUSD"
            },
            {
              "id": "MarketDataCounter:coinbase_packets",
              "type": "MarketDataCounter",
              "instrument": "COINBASE.MONUSD",
              "mode": "packets"
            },
            {
              "id": "Constant:threshold",
              "type": "Constant",
              "value": 2
            }
          ],
          "lookaheads": [
            {
              "id": "TimeLookahead:mid_1s",
              "type": "TimeLookahead",
              "signal": "Midpoint:coinbase",
              "seconds": 1
            },
            {
              "id": "TradeCountLookahead:mid_5_trades",
              "type": "TradeCountLookahead",
              "signal": "Midpoint:coinbase",
              "instrument": "COINBASE.MONUSD",
              "length": 5
            },
            {
              "id": "BBOPriceChangeLookahead:mid_5_prices",
              "type": "BBOPriceChangeLookahead",
              "signal": "Midpoint:coinbase",
              "instrument": "COINBASE.MONUSD",
              "length": 5
            },
            {
              "id": "BBOQuantityChangeLookahead:mid_5_quantities",
              "type": "BBOQuantityChangeLookahead",
              "signal": "Midpoint:coinbase",
              "instrument": "COINBASE.MONUSD",
              "length": 5
            },
            {
              "id": "VolumeLookahead:mid_1000",
              "type": "VolumeLookahead",
              "signal": "Midpoint:coinbase",
              "instrument": "COINBASE.MONUSD",
              "volume": 1000
            },
            {
              "id": "SignalLookahead:mid_packets",
              "type": "SignalLookahead",
              "observation_signal": "Midpoint:coinbase",
              "clock_signal": "MarketDataCounter:coinbase_packets",
              "threshold_signal": "Constant:threshold"
            }
          ],
          "output_signals": ["Midpoint:coinbase"],
          "feeds": [
            {
              "instrument": "COINBASE.MONUSD"
            }
          ]
        }
        "#;

    let config = SignalSamplingConfig::from_json(json).unwrap();

    assert_eq!(config.lookaheads.len(), 6);
    assert_eq!(
        config.lookaheads[5].lookahead_type.as_deref(),
        Some("SignalLookahead")
    );
}

#[test]
fn rejects_event_clock_lookahead_without_instrument() {
    let json = r#"
        {
          "samplers": [
            {
              "id": "ClockSampler:1s",
              "type": "ClockSampler",
              "interval_ms": 1000
            }
          ],
          "signals": [
            {
              "id": "Midpoint:coinbase",
              "type": "Midpoint",
              "instrument": "COINBASE.MONUSD"
            }
          ],
          "lookaheads": [
            {
              "id": "TradeCountLookahead:mid_5",
              "type": "TradeCountLookahead",
              "signal": "Midpoint:coinbase",
              "length": 5
            }
          ],
          "output_signals": ["Midpoint:coinbase"],
          "feeds": [
            {
              "instrument": "COINBASE.MONUSD"
            }
          ]
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "lookaheads[0].instrument: missing string field",
    );
}

#[test]
fn rejects_invalid_eop_signal_sampler_mode() {
    let json = r#"
        {
          "samplers": [
            {
              "type": "EOPSignalSampler",
              "input_signal": "Midpoint:coinbase",
              "threshold": "Constant:threshold",
              "mode": "delta"
            }
          ],
          "signals": [
            {
              "id": "Midpoint:coinbase",
              "type": "Midpoint",
              "instrument": "COINBASE.MONUSD"
            },
            {
              "id": "Constant:threshold",
              "type": "Constant",
              "value": 0.01
            }
          ],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[0].mode: must be absolute or relative, got delta",
    );
}

#[test]
fn rejects_unknown_eop_signal_sampler_signal_refs() {
    let json = r#"
        {
          "samplers": [
            {
              "type": "EOPSignalSampler",
              "input_signal": "Midpoint:missing",
              "threshold": "Constant:threshold",
              "mode": "absolute"
            }
          ],
          "signals": [
            {
              "id": "Constant:threshold",
              "type": "Constant",
              "value": 0.01
            }
          ],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[0].input_signal: unknown signal Midpoint:missing",
    );
}

#[test]
fn rejects_unknown_impulse_sampler_signal_ref() {
    let json = r#"
        {
          "samplers": [
            {
              "type": "ImpulseSampler",
              "input_signal": "TradeAttrImpulse:missing"
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[0].input_signal: unknown signal TradeAttrImpulse:missing",
    );
}

#[test]
fn rejects_unknown_signal_sampling_output_format() {
    let json = r#"
        {
          "samplers": [],
          "signals": [],
          "output_signals": [],
          "feeds": [],
          "output_format": "parquet"
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "unknown output format parquet",
    );
}

#[test]
fn rejects_missing_signal_sampling_signal_outputs() {
    let json = r#"
        {
          "samplers": [],
          "signals": [],
          "feeds": []
        }
        "#;

    let Err(ConfigError::Json(error)) = SignalSamplingConfig::from_json(json) else {
        panic!("expected JSON parse error");
    };
    assert!(error.to_string().contains("missing field `output_signals`"));
}

#[test]
fn rejects_unknown_signal_sampling_signal_output() {
    let json = r#"
        {
          "samplers": [],
          "signals": [],
          "feeds": [],
          "output_signals": ["Midpoint:missing"]
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "output_signals[0]: unknown output signal Midpoint:missing",
    );
}

#[test]
fn rejects_invalid_clock_sampler_interval() {
    let json = r#"
        {
          "samplers": [
            {
              "type": "ClockSampler",
              "interval_ms": 0
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[0].interval_ms: must be positive",
    );
}

#[test]
fn rejects_legacy_trade_sampler_end_of_packet() {
    let json = r#"
        {
          "samplers": [
            {
              "type": "TradeSampler",
              "instrument": "COINBASE.MONUSD",
              "end_of_packet": "true"
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[0].end_of_packet: use intra_packet",
    );
}

#[test]
fn rejects_invalid_trade_sampler_intra_packet() {
    let json = r#"
        {
          "samplers": [
            {
              "type": "TradeSampler",
              "instrument": "COINBASE.MONUSD",
              "intra_packet": "true"
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[0].intra_packet: must be a boolean",
    );
}

#[test]
fn rejects_invalid_book_sampler_intra_packet() {
    let json = r#"
        {
          "samplers": [
            {
              "type": "BookSampler",
              "instrument": "COINBASE.MONUSD",
              "intra_packet": "true"
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[0].intra_packet: must be a boolean",
    );
}

#[test]
fn rejects_legacy_book_sampler_bbo_only_param() {
    let json = r#"
        {
          "samplers": [
            {
              "id": "BookSampler:legacy",
              "type": "BookSampler",
              "instrument": "COINBASE.MONUSD",
              "bbo_only": true
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[0].bbo_only: use bbo_price_only or bbo_quantity_only",
    );
}

#[test]
fn rejects_duplicate_sampler_ids() {
    let json = r#"
        {
          "samplers": [
            {
              "id": "BookSampler:duplicate",
              "type": "BookSampler",
              "instrument": "COINBASE.MONUSD"
            },
            {
              "id": "BookSampler:duplicate",
              "type": "BookSampler",
              "instrument": "OKX.MONUSDT"
            }
          ],
          "signals": [],
          "output_signals": [],
          "feeds": []
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "samplers[1].id: duplicate sampler id BookSampler:duplicate",
    );
}

#[test]
fn rejects_feed_without_instrument() {
    let json = r#"
        {
          "samplers": [],
          "signals": [],
          "output_signals": [],
          "feeds": [
            {
              "exchange": "COINBASE"
            }
          ]
        }
        "#;

    assert_validation_message_contains(
        SignalSamplingConfig::from_json(json),
        "feeds[0].instrument: missing string field",
    );
}

const DEFAULT_VENUE: &str = r#""venue": {
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.01,
    "market_address": "0xmarket",
    "order_entry": "direct"
  }"#;

/// The valid runtime JSON trading Crystal instead of KURU2, with `venue` as the
/// body of the venue object.
fn crystal_runtime_json(venue: &str) -> String {
    let json = valid_runtime_json();
    assert!(json.contains(DEFAULT_VENUE));
    json.replace(
        DEFAULT_VENUE,
        &format!("\"venue\": {{\n    \"type\": \"Crystal\",\n{venue}\n  }}"),
    )
    .replace("KURU2.MONUSDC", "CRYSTAL.MONUSDC")
    // Crystal only accepts post-only resting orders.
    .replace(
        "\"prop_maintain\": 0.3",
        "\"prop_maintain\": 0.3,\n          \"post_only\": true",
    )
}

const CRYSTAL_VENUE: &str = r#"    "instrument": "CRYSTAL.MONUSDC",
    "tick_size": 0.00001,
    "market_address": "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc",
    "deposited_balances": true,
    "max_order_quantity": 500"#;

#[test]
fn parses_crystal_venue() {
    let config = RuntimeConfig::from_json(&crystal_runtime_json(CRYSTAL_VENUE)).unwrap();

    assert_eq!(config.venue.venue_type(), "Crystal");
    assert!(config.venue.as_kuru2().is_none());
    assert_eq!(
        config.venue.instrument(),
        Some(&InstrumentId::from("CRYSTAL.MONUSDC"))
    );
    assert_eq!(config.venue.tick_size(), Some(0.00001));
    let venue = config.venue.as_crystal().unwrap();
    assert_eq!(venue.deposited_balances, Some(true));
    assert_eq!(venue.max_order_quantity, Some(500.0));
    assert_eq!(venue.router_address, None);
}

/// Settlement mode has no safe default, so it must be set.
#[test]
fn crystal_venue_requires_settlement() {
    let venue = CRYSTAL_VENUE.replace("    \"deposited_balances\": true,\n", "");
    let result = RuntimeConfig::from_json(&crystal_runtime_json(&venue));
    assert_validation_message_contains(result, "venue.deposited_balances: required");
}

/// Crystal reports orders once their block executes, so a config still asking
/// for confirmations must not start as if it got them.
#[test]
fn crystal_venue_refuses_confirmations() {
    let venue = format!("{CRYSTAL_VENUE},\n    \"confirmations\": 2");
    assert_json_error_contains(
        RuntimeConfig::from_json(&crystal_runtime_json(&venue)),
        "unknown field `confirmations`",
    );
}

#[test]
fn crystal_venue_rejects_foreign_instruments() {
    let venue = CRYSTAL_VENUE.replace("CRYSTAL.MONUSDC", "OTHER.MONUSDC");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&crystal_runtime_json(&venue)),
        "venue.instrument: Crystal instruments start with CRYSTAL.",
    );
}

#[test]
fn crystal_quoters_must_be_post_only() {
    let json = crystal_runtime_json(CRYSTAL_VENUE);
    assert_eq!(json.matches("\"post_only\": true").count(), 1);
    let json = json.replace("\"post_only\": true", "\"post_only\": false");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&json),
        "strategy.actors[0].post_only: Crystal only accepts post-only resting orders",
    );
}

/// A misspelt safety parameter must fail loudly, not fall back to a default.
#[test]
fn crystal_venue_rejects_unknown_fields() {
    let venue = format!("{CRYSTAL_VENUE},\n    \"max_order_qty\": 1");
    assert_json_error_contains(
        RuntimeConfig::from_json(&crystal_runtime_json(&venue)),
        "unknown field `max_order_qty`",
    );
}

/// The valid runtime JSON trading Perpl instead of Kuru, with `venue` as the
/// body of the venue object.
fn perpl_runtime_json(venue: &str) -> String {
    valid_runtime_json()
        .replace(
            DEFAULT_VENUE,
            &format!("\"venue\": {{\n    \"type\": \"Perpl\",\n{venue}\n  }}"),
        )
        .replace("KURU2.MONUSDC", "PERPL.MONAUSDP")
        // Perpl only accepts post-only resting orders.
        .replace(
            "\"prop_maintain\": 0.3",
            "\"prop_maintain\": 0.3,\n          \"post_only\": true",
        )
}

const PERPL_VENUE: &str = r#"    "instrument": "PERPL.MONAUSDP",
    "tick_size": 0.000001,
    "leverage": 5,
    "max_order_quantity": 10000"#;

#[test]
fn parses_perpl_venue() {
    let config = RuntimeConfig::from_json(&perpl_runtime_json(PERPL_VENUE)).unwrap();

    assert_eq!(config.venue.venue_type(), "Perpl");
    assert!(config.venue.as_crystal().is_none());
    assert_eq!(
        config.venue.instrument(),
        Some(&InstrumentId::from("PERPL.MONAUSDP"))
    );
    assert_eq!(config.venue.tick_size(), Some(0.000001));
    let venue = config.venue.as_perpl().unwrap();
    assert_eq!(venue.leverage, Some(5.0));
    assert_eq!(venue.exchange_address, None);
    assert_eq!(venue.max_order_quantity, Some(10000.0));
}

/// Leverage sets the collateral each order locks, and the exchange reads
/// zero as its maximum, so it has no safe default.
#[test]
fn perpl_venue_requires_leverage() {
    let venue = PERPL_VENUE.replace("    \"leverage\": 5,\n", "");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&perpl_runtime_json(&venue)),
        "venue.leverage: missing numeric field",
    );
}

#[test]
fn perpl_leverage_is_whole_hundredths() {
    let venue = PERPL_VENUE.replace("\"leverage\": 5", "\"leverage\": 2.505");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&perpl_runtime_json(&venue)),
        "venue.leverage: must be a whole number of hundredths",
    );
    let venue = PERPL_VENUE.replace("\"leverage\": 5", "\"leverage\": 2.5");
    assert!(RuntimeConfig::from_json(&perpl_runtime_json(&venue)).is_ok());
}

#[test]
fn perpl_venue_rejects_foreign_instruments() {
    let venue = PERPL_VENUE.replace("PERPL.MONAUSDP", "HYPERLIQUID.MONUSDC");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&perpl_runtime_json(&venue)),
        "venue.instrument: Perpl instruments start with PERPL.",
    );
}

#[test]
fn perpl_quoters_must_be_post_only() {
    let json =
        perpl_runtime_json(PERPL_VENUE).replace("\"post_only\": true", "\"post_only\": false");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&json),
        "strategy.actors[0].post_only: Perpl only accepts post-only resting orders",
    );
}

#[test]
fn perpl_venue_rejects_unknown_fields() {
    let venue = format!("{PERPL_VENUE},\n    \"native_id\": 10");
    assert_json_error_contains(
        RuntimeConfig::from_json(&perpl_runtime_json(&venue)),
        "unknown field `native_id`",
    );
}

/// The valid runtime JSON trading HelloTrade instead of Kuru, with `venue` as
/// the body of the venue object.
fn hellotrade_runtime_json(venue: &str) -> String {
    valid_runtime_json()
        .replace(
            DEFAULT_VENUE,
            &format!("\"venue\": {{\n    \"type\": \"HelloTrade\",\n{venue}\n  }}"),
        )
        .replace("KURU2.MONUSDC", "HELLOTRADE.BTCUSDCP")
}

const HELLOTRADE_VENUE: &str = r#"    "instrument": "HELLOTRADE.BTCUSDCP",
    "tick_size": 0.5,
    "native_id": "BTC",
    "leverage": 5,
    "max_order_quantity": 0.1"#;

#[test]
fn parses_hellotrade_venue() {
    let config = RuntimeConfig::from_json(&hellotrade_runtime_json(HELLOTRADE_VENUE)).unwrap();

    assert_eq!(config.venue.venue_type(), "HelloTrade");
    assert!(config.venue.as_crystal().is_none());
    assert_eq!(
        config.venue.instrument(),
        Some(&InstrumentId::from("HELLOTRADE.BTCUSDCP"))
    );
    assert_eq!(config.venue.tick_size(), Some(0.5));
    let venue = config.venue.as_hellotrade().unwrap();
    assert_eq!(venue.native_id.as_deref(), Some("BTC"));
    assert_eq!(venue.network, None);
    assert_eq!(venue.max_order_quantity, Some(0.1));

    let venue = format!("{HELLOTRADE_VENUE},\n    \"network\": \"testnet\"");
    let config = RuntimeConfig::from_json(&hellotrade_runtime_json(&venue)).unwrap();
    assert_eq!(
        config.venue.as_hellotrade().unwrap().network,
        Some(HelloTradeNetworkConfig::Testnet)
    );
}

#[test]
fn hellotrade_venue_requires_its_native_id_and_instruments() {
    let venue = HELLOTRADE_VENUE.replace("    \"native_id\": \"BTC\",\n", "");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&hellotrade_runtime_json(&venue)),
        "venue.native_id: missing string field",
    );
    let venue = HELLOTRADE_VENUE.replace("HELLOTRADE.BTCUSDCP", "OTHER.BTCUSDCP");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&hellotrade_runtime_json(&venue)),
        "venue.instrument: HelloTrade instruments start with HELLOTRADE.",
    );
}

/// A fee written in bps would charge 10,000 times the real fee.
#[test]
fn hellotrade_fee_rates_are_fractions() {
    let venue = format!("{HELLOTRADE_VENUE},\n    \"taker_fee_rate\": 2");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&hellotrade_runtime_json(&venue)),
        "venue.taker_fee_rate: must be a fraction of notional",
    );
    let venue = format!(
        "{HELLOTRADE_VENUE},\n    \"maker_fee_rate\": -0.0001,\n    \"taker_fee_rate\": 0.0002"
    );
    assert!(RuntimeConfig::from_json(&hellotrade_runtime_json(&venue)).is_ok());
}

#[test]
fn hellotrade_venue_rejects_unknown_fields_and_networks() {
    let venue = format!("{HELLOTRADE_VENUE},\n    \"symbol\": \"BTC\"");
    assert_json_error_contains(
        RuntimeConfig::from_json(&hellotrade_runtime_json(&venue)),
        "unknown field `symbol`",
    );
    let venue = format!("{HELLOTRADE_VENUE},\n    \"network\": \"devnet\"");
    assert_json_error_contains(
        RuntimeConfig::from_json(&hellotrade_runtime_json(&venue)),
        "unknown variant `devnet`",
    );
}

/// The valid runtime JSON trading Hyperliquid instead of Kuru, with `venue`
/// as the body of the venue object.
fn hyperliquid_runtime_json(venue: &str) -> String {
    valid_runtime_json()
        .replace(
            DEFAULT_VENUE,
            &format!("\"venue\": {{\n    \"type\": \"Hyperliquid\",\n{venue}\n  }}"),
        )
        .replace("KURU2.MONUSDC", "HYPERLIQUID.BTCUSDCP")
}

const HYPERLIQUID_VENUE: &str = r#"    "instrument": "HYPERLIQUID.BTCUSDCP",
    "tick_size": 1,
    "native_id": "BTC",
    "leverage": 5,
    "max_order_quantity": 0.01"#;

#[test]
fn parses_hyperliquid_venue() {
    let config = RuntimeConfig::from_json(&hyperliquid_runtime_json(HYPERLIQUID_VENUE)).unwrap();
    assert_eq!(config.venue.venue_type(), "Hyperliquid");
    assert_eq!(
        config.venue.instrument(),
        Some(&InstrumentId::from("HYPERLIQUID.BTCUSDCP"))
    );
    assert_eq!(config.venue.tick_size(), Some(1.0));
    assert_eq!(config.venue.target_base_quantity(), None);
    let venue = config.venue.as_hyperliquid().unwrap();
    assert_eq!(venue.native_id.as_deref(), Some("BTC"));
    assert_eq!(venue.network, None);
    assert_eq!(venue.account_address, None);

    let venue = format!(
        "{HYPERLIQUID_VENUE},\n    \"network\": \"testnet\",\n    \"account_address\": \
         \"0x19E7E376E7C213B7E7e7e46cc70A5dD086DAff2A\""
    );
    let config = RuntimeConfig::from_json(&hyperliquid_runtime_json(&venue)).unwrap();
    let venue = config.venue.as_hyperliquid().unwrap();
    assert_eq!(venue.network, Some(HyperliquidNetworkConfig::Testnet));
    assert!(venue.account_address.is_some());
}

#[test]
fn hyperliquid_venue_trades_one_main_dex_perp() {
    for (venue, expected) in [
        (
            HYPERLIQUID_VENUE.replace("    \"native_id\": \"BTC\",\n", ""),
            "venue.native_id: missing string field",
        ),
        (
            HYPERLIQUID_VENUE.replace("\"BTC\"", "\"xyz:TSLA\""),
            "venue.native_id: must be a perp on Hyperliquid's main dex",
        ),
        (
            HYPERLIQUID_VENUE.replace("\"BTC\"", "\"@107\""),
            "venue.native_id: must be a perp on Hyperliquid's main dex",
        ),
        (
            HYPERLIQUID_VENUE.replace("HYPERLIQUID.BTCUSDCP", "OTHER.BTCUSDCP"),
            "venue.instrument: Hyperliquid instruments start with HYPERLIQUID.",
        ),
        (
            HYPERLIQUID_VENUE.replace("\"leverage\": 5", "\"leverage\": 2.5"),
            "venue.leverage: must be a whole number",
        ),
        (
            format!("{HYPERLIQUID_VENUE},\n    \"account_address\": \"0x1234\""),
            "venue.account_address: must be a 0x-prefixed 20-byte hex address",
        ),
    ] {
        assert_validation_message_contains(
            RuntimeConfig::from_json(&hyperliquid_runtime_json(&venue)),
            expected,
        );
    }
    let venue = format!("{HYPERLIQUID_VENUE},\n    \"maker_fee_rate\": 0");
    assert_json_error_contains(
        RuntimeConfig::from_json(&hyperliquid_runtime_json(&venue)),
        "unknown field `maker_fee_rate`",
    );
}

/// The valid runtime JSON trading KURU2, with `venue` as the venue body.
fn kuru2_runtime_json(venue: &str) -> String {
    valid_runtime_json().replace(
        DEFAULT_VENUE,
        &format!("\"venue\": {{\n    \"type\": \"Kuru2\",\n{venue}\n  }}"),
    )
}

const KURU2_VENUE: &str = r#"    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.00001,
    "market_address": "0xc9dE998e272d59a19CEA3783C8dd44f87A86405D",
    "account_id": 42,
    "max_order_quantity": 5000"#;

#[test]
fn parses_kuru2_venue() {
    let config = RuntimeConfig::from_json(&kuru2_runtime_json(KURU2_VENUE)).unwrap();

    assert_eq!(config.venue.venue_type(), "Kuru2");
    assert_eq!(
        config.venue.instrument(),
        Some(&InstrumentId::from("KURU2.MONUSDC"))
    );
    assert_eq!(config.venue.tick_size(), Some(0.00001));
    let venue = config.venue.as_kuru2().unwrap();
    assert_eq!(
        venue.params.get("account_id").and_then(Value::as_u64),
        Some(42)
    );
    assert_eq!(venue.symbol, None);
}

#[test]
fn spot_venues_take_a_non_negative_target_base_quantity() {
    let kuru2 = format!("{KURU2_VENUE},\n    \"target_base_quantity\": 0.04");
    let config = RuntimeConfig::from_json(&kuru2_runtime_json(&kuru2)).unwrap();
    assert_eq!(config.venue.target_base_quantity(), Some(0.04));
    let crystal = format!("{CRYSTAL_VENUE},\n    \"target_base_quantity\": 1500");
    let config = RuntimeConfig::from_json(&crystal_runtime_json(&crystal)).unwrap();
    assert_eq!(config.venue.target_base_quantity(), Some(1500.0));
    let config = RuntimeConfig::from_json(&kuru2_runtime_json(KURU2_VENUE)).unwrap();
    assert_eq!(config.venue.target_base_quantity(), None);

    let negative = format!("{KURU2_VENUE},\n    \"target_base_quantity\": -0.04");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&kuru2_runtime_json(&negative)),
        "venue.target_base_quantity: must be non-negative",
    );
}

#[test]
fn kuru2_venue_rejects_foreign_instruments_bad_accounts_and_unknown_fields() {
    let venue = KURU2_VENUE.replace("KURU2.MONUSDC", "OTHER.MONUSDC");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&kuru2_runtime_json(&venue)),
        "venue.instrument: Kuru2 instruments start with KURU2.",
    );
    let venue = KURU2_VENUE.replace("\"account_id\": 42", "\"account_id\": 1099511627776");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&kuru2_runtime_json(&venue)),
        "venue.account_id: must be a positive integer below 2^40",
    );
    let json = kuru2_runtime_json(KURU2_VENUE).replace(
        "{\n          \"instrument\": \"KURU2.MONUSDC\"\n        },",
        "",
    );
    assert_validation_message_contains(
        RuntimeConfig::from_json(&json),
        "strategy.feeds: must include the Kuru2 venue instrument KURU2.MONUSDC",
    );
    let venue = format!("{KURU2_VENUE},\n    \"max_order_qty\": 1");
    assert_validation_message_contains(
        RuntimeConfig::from_json(&kuru2_runtime_json(&venue)),
        "venue.max_order_qty: unknown Kuru2 field",
    );
}

/// Only a venue with a native modify takes a Quoter in `modify` mode; on the
/// others a modify of an order that just filled stacks a new order. KURU2
/// takes one when the Quoter is post-only.
#[test]
fn modify_quoters_need_a_venue_with_a_native_modify() {
    let with_modify = |json: String| {
        assert_eq!(json.matches("\"prop_maintain\": 0.3").count(), 1);
        json.replace(
            "\"prop_maintain\": 0.3",
            "\"prop_maintain\": 0.3, \"price_change_mode\": \"modify\"",
        )
    };
    for json in [
        crystal_runtime_json(CRYSTAL_VENUE),
        perpl_runtime_json(PERPL_VENUE),
    ] {
        let config = RuntimeConfig::from_json(&with_modify(json)).unwrap();
        assert!(config.venue.supports_native_modify());
    }
    for (json, venue_type) in [
        (hellotrade_runtime_json(HELLOTRADE_VENUE), "HelloTrade"),
        (hyperliquid_runtime_json(HYPERLIQUID_VENUE), "Hyperliquid"),
    ] {
        assert!(
            !RuntimeConfig::from_json(&json)
                .unwrap()
                .venue
                .supports_native_modify()
        );
        assert_validation_message_contains(
            RuntimeConfig::from_json(&with_modify(json)),
            &format!("strategy.actors[0].price_change_mode: {venue_type} has no native modify"),
        );
    }

    // KURU2 replaces a post-only order in place, in one transaction, so it
    // takes a post-only modify Quoter and refuses any other.
    let kuru2 = kuru2_runtime_json(KURU2_VENUE);
    assert!(
        !RuntimeConfig::from_json(&kuru2)
            .unwrap()
            .venue
            .supports_native_modify()
    );
    assert_validation_message_contains(
        RuntimeConfig::from_json(&with_modify(kuru2.clone())),
        "strategy.actors[0].price_change_mode: Kuru2 sends a modify as one in-place replace only for a post-only Quoter",
    );
    let post_only = with_modify(kuru2).replace(
        "\"price_change_mode\": \"modify\"",
        "\"price_change_mode\": \"modify\", \"post_only\": true",
    );
    RuntimeConfig::from_json(&post_only).unwrap();
}

fn assert_validation_message_contains<T>(result: Result<T, ConfigError>, expected: &str) {
    let Err(ConfigError::Validation(errors)) = result else {
        panic!("expected validation error");
    };
    let messages = errors
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        messages.contains(expected),
        "expected validation messages to contain {expected:?}, got:\n{messages}"
    );
}

fn assert_json_error_contains<T>(result: Result<T, ConfigError>, expected: &str) {
    let Err(ConfigError::Json(error)) = result else {
        panic!("expected JSON parse error");
    };
    let message = error.to_string();
    assert!(
        message.contains(expected),
        "expected JSON error to contain {expected:?}, got:\n{message}"
    );
}

fn valid_runtime_json() -> String {
    let strategy = VALID_STRATEGY.replace(
        "      \"pnl_monitor_params\": {",
        "      \"pnl_mark_signal\": \"LinearCombination:fair\",\n      \"pnl_monitor_params\": {",
    );
    valid_runtime_json_with_strategy(&strategy)
}

fn valid_runtime_json_with_strategy(strategy: &str) -> String {
    format!(
        r#"{{
  "strategy_id": "Strategy:test",
  "venue": {{
    "type": "Kuru2",
    "instrument": "KURU2.MONUSDC",
    "tick_size": 0.01,
    "market_address": "0xmarket",
    "order_entry": "direct"
  }},
  "strategy": {strategy},
  "post_trade": {{
    "async_queue_capacity": 4096
  }}
}}"#
    )
}

/// A `direct` KURU2 venue may set its gas limits and fee caps; each is checked,
/// and under Relay (where Kuru pays the gas) they are refused, not ignored.
#[test]
fn kuru2_direct_venue_takes_gas_limits_and_fee_caps() {
    let direct = |extra: &str| {
        kuru2_runtime_json(&format!(
            "{KURU2_VENUE},\n    \"order_entry\": \"direct\",\n{extra}"
        ))
    };
    let config = RuntimeConfig::from_json(&direct(
        r#"    "gas": {"packed_base": 260000, "packed_per_op": 70000, "ioc": 450000},
    "max_fee_per_gas_gwei": 250,
    "max_priority_fee_per_gas_gwei": 2.5"#,
    ))
    .unwrap();
    let venue = config.venue.as_kuru2().unwrap();
    assert_eq!(venue.params["gas"]["packed_per_op"], Value::from(70000));
    assert_eq!(
        venue.params["max_priority_fee_per_gas_gwei"],
        Value::from(2.5)
    );
    // A tip of 0 is allowed.
    RuntimeConfig::from_json(&direct(r#"    "max_priority_fee_per_gas_gwei": 0"#)).unwrap();

    for (extra, message) in [
        (
            r#"    "gas": {"packed_bse": 260000}"#,
            "venue.gas.packed_bse: unknown gas field",
        ),
        (
            r#"    "gas": {"packed_base": 0}"#,
            "venue.gas.packed_base: must be a positive whole number of gas",
        ),
        (
            r#"    "gas": {"ioc": 1.5}"#,
            "venue.gas.ioc: must be a positive whole number of gas",
        ),
        (r#"    "gas": 500000"#, "venue.gas: must be an object"),
        (
            r#"    "max_fee_per_gas_gwei": 0"#,
            "venue.max_fee_per_gas_gwei: must be a positive number of gwei",
        ),
        (
            r#"    "max_priority_fee_per_gas_gwei": -1"#,
            "venue.max_priority_fee_per_gas_gwei: must be a number of gwei",
        ),
        (
            r#"    "max_fee_per_gas_gwei": 100,
    "max_priority_fee_per_gas_gwei": 150"#,
            "venue.max_priority_fee_per_gas_gwei: is above venue.max_fee_per_gas_gwei",
        ),
    ] {
        assert_validation_message_contains(RuntimeConfig::from_json(&direct(extra)), message);
    }

    let relay = kuru2_runtime_json(&format!(
        "{KURU2_VENUE},\n    \"gas\": {{\"packed_base\": 260000}},\n    \"max_priority_fee_per_gas_gwei\": 2"
    ));
    for key in ["venue.gas", "venue.max_priority_fee_per_gas_gwei"] {
        assert_validation_message_contains(
            RuntimeConfig::from_json(&relay),
            &format!("{key}: only applies with venue.order_entry direct"),
        );
    }
}

#[test]
fn kuru2_order_entry_is_relay_or_direct_and_relay_needs_an_account() {
    let without_account = KURU2_VENUE.replace("\n    \"account_id\": 42,", "");
    // Relay, explicitly or by default, needs the owner's account.
    for venue in [
        without_account.clone(),
        format!("{without_account},\n    \"order_entry\": \"relay\""),
    ] {
        assert_validation_message_contains(
            RuntimeConfig::from_json(&kuru2_runtime_json(&venue)),
            "venue.account_id: is required when venue.order_entry is relay",
        );
    }
    // Direct trades the signer's own account by default.
    let direct = format!("{without_account},\n    \"order_entry\": \"direct\"");
    let config = RuntimeConfig::from_json(&kuru2_runtime_json(&direct)).unwrap();
    assert_eq!(
        config.venue.as_kuru2().unwrap().params.get("order_entry"),
        Some(&Value::from("direct"))
    );
    let bad = format!("{},\n    \"order_entry\": \"websocket\"", KURU2_VENUE);
    assert_validation_message_contains(
        RuntimeConfig::from_json(&kuru2_runtime_json(&bad)),
        "venue.order_entry: must be \"relay\" or \"direct\"",
    );
}
