use super::*;
use algo_mm_config::DataCaptureConfig;
use algo_mm_engine::{ClockTick, EventLoopHandler, MarketDataEngine};
use algo_mm_valuation::SignalRegistry;
use serde_json::json;

const SECOND: u64 = 1_000_000_000;

fn capture(lookaheads: serde_json::Value) -> (DataCaptureProcess, MarketDataEngine) {
    let config = DataCaptureConfig::from_json(
        &json!({
            "signals": [{"id": "Constant:x", "type": "Constant", "value": 42}],
            "capture_signals": ["Constant:x"],
            "samplers": [{"id": "ClockSampler:s", "type": "ClockSampler", "interval_ms": 1000}],
            "lookaheads": lookaheads,
            "feeds": []
        })
        .to_string(),
    )
    .unwrap();
    let engine = MarketDataEngine::from_signal_configs(
        &config.signals,
        vec![],
        &SignalRegistry::with_builtins(),
    )
    .unwrap();
    (
        DataCaptureProcess::new(&config, 0, 10 * SECOND).unwrap(),
        engine,
    )
}

#[test]
fn clock_callbacks_write_and_release_rows_during_capture() {
    let (mut capture, mut engine) = capture(json!([]));
    let mut output = Vec::new();
    for second in 1..10 {
        SignalDumpCsvHandler {
            market_data: &mut engine,
            data_capture: &mut capture,
            writer: Some(&mut output),
        }
        .on_clock_tick(ClockTick {
            timestamp_ns: second * SECOND,
            time_clock: false,
            timer_tokens: vec![0],
        })
        .unwrap();
        assert!(capture.rows.is_empty());
        assert_eq!(
            output.iter().filter(|byte| **byte == b'\n').count(),
            second as usize + 1
        );
    }
    capture.write_ready_csv(&mut output, true).unwrap();
    assert_eq!(output.iter().filter(|byte| **byte == b'\n').count(), 10);
}

#[test]
fn time_lookaheads_survive_draining_and_out_of_range_cells_do_not_block() {
    let (mut capture, engine) = capture(json!([
        {"id": "TimeLookahead:one", "type": "TimeLookahead", "signal": "Constant:x", "seconds": 1}
    ]));
    let mut output = Vec::new();
    for second in 1..10 {
        capture.append_row(second * SECOND, vec![true], &engine);
        capture.fulfill_time_lookaheads_at(second * SECOND, &engine);
        capture.write_ready_csv(&mut output, false).unwrap();
        assert_eq!(capture.rows.len(), if second == 9 { 0 } else { 1 });
    }
    let csv = String::from_utf8(output).unwrap();
    assert_eq!(csv.lines().count(), 10);
    for line in csv.lines().skip(1).take(8) {
        assert!(line.ends_with(",42.000000,42.000000"), "{line}");
    }
    assert!(csv.lines().last().unwrap().ends_with(",42.000000,"));
}

#[test]
fn unresolved_event_lookaheads_remain_blank_at_end() {
    let (mut capture, engine) = capture(json!([
        {"id": "TradeCountLookahead:one", "type": "TradeCountLookahead", "signal": "Constant:x",
         "instrument": "KURU.MONUSDC", "length": 1}
    ]));
    let mut output = Vec::new();
    for second in 1..4 {
        capture.append_row(second * SECOND, vec![true], &engine);
        capture.write_ready_csv(&mut output, false).unwrap();
    }
    assert_eq!(capture.rows.len(), 3);
    assert_eq!(output.iter().filter(|byte| **byte == b'\n').count(), 1);
    let expected = capture.to_csv();
    capture.write_ready_csv(&mut output, true).unwrap();
    assert_eq!(String::from_utf8(output).unwrap(), expected);
    assert!(capture.rows.is_empty());
}

#[test]
fn failed_write_propagates_without_releasing_the_row() {
    let (mut capture, engine) = capture(json!([]));
    capture.write_ready_csv(&mut Vec::new(), false).unwrap();
    capture.append_row(SECOND, vec![true], &engine);
    let mut full_writer = &mut [0_u8; 0][..];
    let error = capture
        .write_ready_csv(&mut full_writer, false)
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::WriteZero);
    assert_eq!(capture.rows.len(), 1);
    assert_eq!(capture.first_row_index, 0);
}

#[test]
fn clock_callback_propagates_output_errors() {
    let (mut capture, mut engine) = capture(json!([]));
    let mut full_writer = &mut [0_u8; 0][..];
    let error = SignalDumpCsvHandler {
        market_data: &mut engine,
        data_capture: &mut capture,
        writer: Some(&mut full_writer),
    }
    .on_clock_tick(ClockTick {
        timestamp_ns: SECOND,
        time_clock: false,
        timer_tokens: vec![0],
    })
    .unwrap_err();
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::WriteZero
    );
    assert_eq!(capture.rows.len(), 1);
}

#[test]
fn empty_capture_writes_exactly_one_header() {
    let (mut capture, _) = capture(json!([]));
    let expected = capture.to_csv();
    let mut output = Vec::new();
    capture.write_ready_csv(&mut output, false).unwrap();
    capture.write_ready_csv(&mut output, true).unwrap();
    assert_eq!(String::from_utf8(output).unwrap(), expected);
    assert_eq!(expected.lines().count(), 1);
}
