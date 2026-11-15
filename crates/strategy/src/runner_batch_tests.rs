use super::*;
use crate::RuntimeBuildOptions;
use algo_mm_config::StrategyConfig;
use algo_mm_core::{OrderType, Side, TimeInForce};
use algo_mm_execution::{
    BatchSendError, CancelOrderRequest, SubmitOrderRequest, TimedActionLifecycle,
};
use algo_mm_post_trade::{
    BboRecord, DecisionContextRecord, InMemoryPostTradeSink, PostTradeRecord, RecordStrategyMode,
};
use algo_mm_signals::SignalRegistry;

#[derive(Default)]
struct PartialVenue {
    timings: Vec<TimedActionLifecycle>,
    unhealthy: bool,
}

impl ExecutionVenue for PartialVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        true
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        std::mem::take(&mut self.timings)
    }
    fn check_health(&mut self) -> Result<(), ExecutionError> {
        if self.unhealthy {
            return Err(ExecutionError::new("venue failed"));
        }
        Ok(())
    }
    fn send_batch(&mut self, requests: &[OrderRequest]) -> Result<(), BatchSendError> {
        // The buy-side transaction is queued; the sell-side transaction fails.
        Err(BatchSendError {
            error: ExecutionError::new("sell queue full"),
            sent_internal_order_ids: requests
                .iter()
                .filter(|r| r.side() == Side::Buy)
                .map(|r| r.internal_order_id().clone())
                .collect(),
        })
    }
}

/// A Quoter on `KURU.MONUSDC` priced from `REF.MONUSDC`.
fn engine() -> StrategyEngine {
    let config = StrategyConfig::from_json(
        r#"
        {
          "actors": [
            {
              "id": "Quoter:runner",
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
            {
              "id": "Midpoint:fair",
              "type": "Midpoint",
              "instrument": "REF.MONUSDC"
            }
          ],
          "feeds": [
            {
              "instrument": "KURU.MONUSDC"
            },
            {
              "instrument": "REF.MONUSDC"
            }
          ],
          "starting_position": 0,
          "pnl_monitor_params": {
            "drawdown_reduce": 500,
            "drawdown_shutdown": 1500,
            "pnl_mark_resume_delay_seconds": 0
          }
        }
        "#,
    )
    .unwrap();
    StrategyEngine::from_config(
        &config,
        &RuntimeBuildOptions::new(0.01).with_strategy_id("Strategy:runner"),
        &SignalRegistry::with_builtins(),
    )
    .unwrap()
}

#[test]
fn partial_batch_failure_preserves_both_legs_until_timing_arrives() {
    let mut runner = StrategyRunner::new(
        engine(),
        PartialVenue::default(),
        InMemoryPostTradeSink::new(),
    );
    let mut requests = Vec::new();
    for (side, old, new) in [
        (Side::Buy, "buy-old", "buy-new"),
        (Side::Sell, "sell-old", "sell-new"),
    ] {
        requests.push(OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 1,
            internal_order_id: old.into(),
            venue_order_id: Some(old.into()),
            actor_id: "Quoter:runner".into(),
            instrument: "KURU.MONUSDC".into(),
            side,
        }));
        requests.push(OrderRequest::Submit(SubmitOrderRequest {
            timestamp: 1,
            internal_order_id: new.into(),
            actor_id: "Quoter:runner".into(),
            instrument: "KURU.MONUSDC".into(),
            side,
            price: 100.0,
            quantity: 1.0,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        }));
    }
    // Successful IDs are not a prefix of the input.
    requests.swap(1, 2);
    let records: Vec<_> = requests
        .iter()
        .map(|request| {
            ActionRecord::from_order_request(
                request,
                DecisionContextRecord {
                    strategy_id: "Strategy:runner".into(),
                    prod_strategy_id: 0,
                    actor_type: "Quoter".into(),
                    strategy_mode: RecordStrategyMode::Normal,
                    position_instr: 0.0,
                    fair_value_signal_id: "Midpoint:fair".into(),
                    fair_value: 100.0,
                    fair_value_is_valid: true,
                    bbo: BboRecord {
                        best_bid_price: None,
                        best_bid_quantity: None,
                        best_ask_price: None,
                        best_ask_quantity: None,
                    },
                    top_level_signals: Vec::new(),
                },
            )
        })
        .collect();
    let error = runner
        .send_requests_and_write_action_records(&requests, &records)
        .unwrap_err();
    assert!(
        matches!(error, StrategyRunnerError::Venue(error) if error.message() == "sell queue full")
    );
    assert_eq!(runner.pending_action_records.len(), 2);
    for id in ["buy-old", "buy-new"] {
        assert!(
            runner
                .pending_action_records
                .contains_key(&InternalOrderId::from(id))
        );
    }
    assert!(runner.post_trade_sink.records().is_empty());
    // Even a stray timing for an unsent request must not resurrect its record.
    for id in ["buy-old", "buy-new", "sell-new"] {
        runner.venue.timings.push(TimedActionLifecycle::new(
            id.into(),
            ActionLifecycleTimestamps {
                rpc_submit_start_ts: Some(10),
                rpc_submit_done_ts: Some(20),
                ..Default::default()
            },
        ));
    }
    // The venue failing after it timed the sends must not lose their records.
    runner.venue.unhealthy = true;
    assert!(runner.poll_venue().is_err());
    assert!(runner.pending_action_records.is_empty());
    let written = runner.post_trade_sink.records();
    assert_eq!(written.len(), 2);
    for (record, id) in written.iter().zip(["buy-old", "buy-new"]) {
        let PostTradeRecord::Action(record) = record else {
            panic!("expected action")
        };
        assert_eq!(record.internal_order_id.as_ref().unwrap().as_str(), id);
        assert_eq!(record.lifecycle_timestamps.rpc_submit_done_ts, Some(20));
    }
}

/// Counts how often the runner reads the venue's action timings.
#[derive(Default)]
struct CountingVenue {
    timing_reads: usize,
}

impl ExecutionVenue for CountingVenue {
    fn submit(&mut self, _: SubmitOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn cancel(&mut self, _: CancelOrderRequest) -> Result<(), ExecutionError> {
        unreachable!()
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        Vec::new()
    }
    fn defers_action_records_until_timing(&self) -> bool {
        true
    }
    fn poll_action_lifecycle_timestamps(&mut self) -> Vec<TimedActionLifecycle> {
        self.timing_reads += 1;
        Vec::new()
    }
}

/// The live loop polls the venue at least twice per market-data message, and
/// nearly every poll finds nothing; such a poll reads the timings once.
#[test]
fn a_poll_with_no_events_reads_timings_once() {
    let mut runner = StrategyRunner::new(
        engine(),
        CountingVenue::default(),
        InMemoryPostTradeSink::new(),
    );

    assert!(runner.poll_venue().unwrap().is_empty());
    assert_eq!(runner.venue.timing_reads, 1);

    let (fair_values, books) = (BTreeMap::new(), BTreeMap::new());
    assert!(
        runner
            .poll_venue_with_context(&fair_values, &books)
            .unwrap()
            .is_empty()
    );
    assert_eq!(runner.venue.timing_reads, 2);
}
