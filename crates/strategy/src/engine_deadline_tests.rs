use super::*;
use crate::RuntimeBuildOptions;
use algo_mm_core::Side;
use algo_mm_engine::BookSnapshot;
use algo_mm_execution::OrderRequest;
use algo_mm_feed::{BookUpdate, FeedBookLevel};
use algo_mm_signals::SignalRegistry;

const RESUME_DELAY_NS: Timestamp = 5_000_000_000;

/// A quoter on KURU valued off REF's midpoint, which is also its PnL mark,
/// with a 5 s resume delay.
fn engine() -> StrategyEngine {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:test",
              "type": "Quoter",
              "valuation": "Midpoint:fair",
              "instrument": "KURU.MONUSDC",
              "quantity": 1000,
              "iterations_widen": 50,
              "iterations_max": 100,
              "baseline_edge_bps": 2,
              "prop_skew_entry": 0.5,
              "prop_skew_exit": 0.25,
              "prop_maintain": 0.3
            }
          ],
          "signals": [
            {"id": "Midpoint:fair", "type": "Midpoint", "instrument": "REF.MONUSDC"}
          ],
          "feeds": [{"instrument": "KURU.MONUSDC"}, {"instrument": "REF.MONUSDC"}],
          "starting_position": 0,
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 5
          }
        }
        "#,
    )
    .unwrap();
    let mut engine = StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01),
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    // Seeded empty, as a recorder's first snapshot can be, then built up.
    for instrument in ["KURU.MONUSDC", "REF.MONUSDC"] {
        engine.market_data.on_book_snapshot(BookSnapshot::new(
            0,
            instrument,
            vec![FeedBookLevel::aggregate(1.0, 1.0)],
            vec![FeedBookLevel::aggregate(2.0, 1.0)],
        ));
        for (side, price) in [(Side::Buy, 1.0), (Side::Sell, 2.0)] {
            engine
                .market_data
                .on_book_update(instrument, BookUpdate::new(0, side, price, 1.0, 0.0));
        }
    }
    for (instrument, side, price) in [
        ("REF.MONUSDC", Side::Buy, 99.0),
        ("REF.MONUSDC", Side::Sell, 101.0),
        ("KURU.MONUSDC", Side::Buy, 99.0),
        ("KURU.MONUSDC", Side::Sell, 101.0),
    ] {
        engine
            .on_market_data_packet(MarketDataPacket::book_update(
                instrument,
                BookUpdate::new(1, side, price, 0.0, 10_000.0),
            ))
            .unwrap();
    }
    engine
}

fn ref_ask(
    engine: &mut StrategyEngine,
    timestamp: Timestamp,
    quantity: f64,
) -> StrategyEngineCycle {
    engine
        .on_market_data_packet(MarketDataPacket::book_update(
            "REF.MONUSDC",
            BookUpdate::new(timestamp, Side::Sell, 101.0, quantity, 10_000.0),
        ))
        .unwrap()
}

fn submits(cycle: &StrategyEngineCycle) -> usize {
    cycle
        .order_requests
        .iter()
        .filter(|request| matches!(request, OrderRequest::Submit(_)))
        .count()
}

/// Paused from the start, while REF's book was one-sided, and valid since its
/// ask arrived at 1 ns; a packet at 3 s that moves nothing leaves it paused.
fn paused_with_marks_valid_since_1ns() -> StrategyEngine {
    let mut engine = engine();
    assert_eq!(engine.strategy.state.mode, StrategyMode::NormalPaused);
    assert_eq!(engine.strategy.state.pnl_marks_valid_since, Some(1));

    let cycle = ref_ask(&mut engine, 3_000_000_000, 10_000.0);
    assert_eq!(submits(&cycle), 0);
    assert_eq!(engine.strategy.state.mode, StrategyMode::NormalPaused);
    engine
}

#[test]
fn a_deadline_cycle_resumes_a_paused_strategy_at_its_deadline() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let deadline_ns = 1 + RESUME_DELAY_NS;
    assert_eq!(engine.next_deadline_ns(), Some(deadline_ns));

    let cycle = engine
        .on_deadline(deadline_ns, ActionTriggerType::PnlMarkResume)
        .unwrap();

    assert_eq!(engine.strategy.state.mode, StrategyMode::Normal);
    assert!(submits(&cycle) > 0, "the resumed strategy quotes");
    assert!(cycle.action_records.iter().all(|record| record.trigger_type
        == ActionTriggerType::PnlMarkResume
        && record.timestamp == deadline_ns));
    assert_eq!(engine.market_data.now_ns(), deadline_ns);
    assert_eq!(engine.next_deadline_ns(), None);
}

/// A deadline cycle before the resume deadline, such as a live feed hold
/// released, neither resumes nor uses up the deadline still to come.
#[test]
fn an_earlier_deadline_cycle_leaves_the_resume_pending() {
    let mut engine = paused_with_marks_valid_since_1ns();

    engine
        .on_deadline(4_000_000_000, ActionTriggerType::FeedHoldReleased)
        .unwrap();

    assert_eq!(engine.strategy.state.mode, StrategyMode::NormalPaused);
    assert_eq!(engine.next_deadline_ns(), Some(1 + RESUME_DELAY_NS));
}

/// Once a deadline cycle has run for a deadline it is not reported again, even
/// while the state still holds it, so a cycle that could not clear it is never
/// run for it over and over.
#[test]
fn a_deadline_is_not_reported_once_a_cycle_ran_for_it() {
    let mut engine = paused_with_marks_valid_since_1ns();
    let deadline_ns = 1 + RESUME_DELAY_NS;

    engine.serve_deadline(deadline_ns);

    assert_eq!(
        engine.strategy.state.pnl_mark_resume_deadline_ns(),
        Some(deadline_ns)
    );
    assert_eq!(engine.next_deadline_ns(), None);
}
