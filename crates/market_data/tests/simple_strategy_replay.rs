use algo_mm_config::StrategyConfig;
use algo_mm_core::{InstrumentId, OrderType, Side, TimeInForce};
use algo_mm_execution::OrderRequest;
use algo_mm_market_data::replay::{HistoricalMarketDataReader, HistoricalReplayRun};
use algo_mm_signals::SignalRegistry;
use algo_mm_strategy::{RuntimeBuildOptions, StrategyEngine, cancel_identifier_for_instrument};
use anyhow::Result;
use std::path::PathBuf;

#[test]
fn simple_strategy_replays_coinbase_valuation_and_kuru_orders() -> Result<()> {
    let init_ns = 1_780_477_200_000_000_000;
    let start_ns = 1_780_480_188_000_000_000;
    let end_ns = 1_780_480_198_000_000_000;

    let config = StrategyConfig::from_json(
        r#"{
            "actors": [
                {
                    "id": "Quoter:simple",
                    "type": "Quoter",
                    "valuation": "LinearCombination:val",
                    "instrument": "KURU.MONUSDC",
                    "quantity": 1000,
                    "iterations_widen": 2.5,
                    "iterations_max": 5,
                    "baseline_edge_bps": 2,
                    "prop_skew_entry": 0.5,
                    "prop_skew_exit": 0.25,
                    "prop_maintain": 0
                }
            ],
            "signals": [
                {
                    "id": "Midpoint:coinbase",
                    "type": "Midpoint",
                    "instrument": "COINBASE.MONUSD"
                },
                {
                    "id": "PriceForSize:coinbase",
                    "type": "PriceForSize",
                    "instrument": "COINBASE.MONUSD",
                    "target_qty": 1000000
                },
                {
                    "id": "LinearCombination:val",
                    "type": "LinearCombination",
                    "weights": [0.2, 0.8],
                    "signals": ["Midpoint:coinbase", "PriceForSize:coinbase"]
                }
            ],
            "feeds": [
                { "instrument": "COINBASE.MONUSD" },
                { "instrument": "KURU.MONUSDC" }
            ],
            "pnl_monitor_params": {
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1500,
                "pnl_mark_resume_delay_seconds": 0
            },
            "max_short_position": 10000
        }"#,
    )?;
    let coinbase_instrument = InstrumentId::from("COINBASE.MONUSD");
    let kuru_instrument = InstrumentId::from("KURU.MONUSDC");
    let options = RuntimeBuildOptions::new(0.000001).with_cancel_identifier_for_instrument(
        kuru_instrument.clone(),
        cancel_identifier_for_instrument(&kuru_instrument),
    );
    let mut engine =
        StrategyEngine::from_config(&config, &options, &SignalRegistry::with_builtins())?;
    let replay = HistoricalReplayRun::new(
        HistoricalMarketDataReader::new(Some(fixture_root()), None)?,
        [coinbase_instrument, kuru_instrument],
        init_ns,
        end_ns,
    )?;

    let mut submitted_prices = Vec::new();
    for packet in replay.load_packets()? {
        let cycle = engine.on_market_data_packet_with_start_time(packet, start_ns)?;
        for request in cycle.order_requests {
            if let OrderRequest::Submit(request) = request {
                submitted_prices.push((request.side, request.price));
                assert_eq!(request.instrument.as_str(), "KURU.MONUSDC");
                assert_eq!(request.order_type, OrderType::Limit);
                assert_eq!(request.time_in_force, TimeInForce::Gtc);
                assert_eq!(request.quantity, 1000.0);
            }
        }
    }

    assert!(
        !submitted_prices.is_empty(),
        "strategy did not submit any orders"
    );
    assert_eq!(
        submitted_prices.iter().take(2).copied().collect::<Vec<_>>(),
        vec![(Side::Buy, 0.021015), (Side::Sell, 0.021025)]
    );
    Ok(())
}

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("tests/fixtures/market_data")
}
