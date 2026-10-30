use algo_mm_core::{InstrumentId, Side, Timestamp};
use algo_mm_execution::OrderEvent;
use algo_mm_strategy::{StrategyEngine, StrategyEngineOrderEventCycle};
use serde::{Deserialize, Serialize};
use std::collections::VecDeque;

/// How long after a fill each markout marks it.
pub(crate) const MARKOUT_HORIZONS_SECONDS: [u64; 5] = [1, 2, 4, 8, 16];

const NANOS_PER_SECOND: u64 = 1_000_000_000;

/// The timer clock that scores markouts, so no packet pays for them. The live
/// loop fires it on the wall clock and only when no packet is waiting, so
/// scoring never delays one.
pub(crate) const MARKOUT_TIMER_TOKEN: usize = 0;

/// How often that timer scores. A fill is marked at the first tick at or after
/// its horizon, so this is also how late a mark can be: a tenth of the 1s
/// horizon, and less of the longer ones. Scoring a tick costs tens of
/// nanoseconds when nothing is due, so this can go lower if the 1s column
/// needs a tighter mark.
pub(crate) const MARKOUT_TIMER_INTERVAL_NS: Timestamp = NANOS_PER_SECOND / 10;

/// Every fill this session marked to its instrument's PnL mark signal a fixed
/// time after it, summed in the quote currency at each horizon. A fill counts
/// toward a horizon only once that much time has passed since it, so the
/// shorter horizons always cover at least the fills the longer ones do.
#[derive(Clone, Debug, Default)]
pub(crate) struct FillMarkouts {
    horizons: [MarkoutHorizon; MARKOUT_HORIZONS_SECONDS.len()],
}

#[derive(Clone, Debug, Default)]
struct MarkoutHorizon {
    /// Fills too recent to mark at this horizon, oldest first.
    pending: VecDeque<MarkoutFill>,
    markout_quote: f64,
}

#[derive(Clone, Debug)]
struct MarkoutFill {
    timestamp_ns: Timestamp,
    instrument: InstrumentId,
    /// Positive for a buy, so a mark above the fill price is a gain either way.
    signed_quantity: f64,
    price: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct StrategyMarkoutSnapshot {
    pub(crate) horizon_seconds: u64,
    /// Rounded to two decimals.
    pub(crate) markout_quote: f64,
}

impl FillMarkouts {
    /// Take the fill an order event cycle applied, if any, as of `now_ns`: the
    /// wall clock the markouts are timed by, not the venue's fill timestamp.
    pub(crate) fn record_cycle(
        &mut self,
        cycle: &StrategyEngineOrderEventCycle,
        engine: &StrategyEngine,
        now_ns: Timestamp,
    ) {
        let Some(OrderEvent::Filled {
            internal_order_id,
            side,
            price,
            quantity,
            ..
        }) = &cycle.applied_order_event
        else {
            return;
        };
        if let Some(order) = engine.order_manager.live_order(internal_order_id) {
            self.record_fill(now_ns, order.instrument.clone(), *side, *price, *quantity);
        }
    }

    pub(crate) fn record_fill(
        &mut self,
        timestamp_ns: Timestamp,
        instrument: InstrumentId,
        side: Side,
        price: f64,
        quantity: f64,
    ) {
        let signed_quantity = match side {
            Side::Buy => quantity,
            Side::Sell => -quantity,
        };
        let fill = MarkoutFill {
            timestamp_ns,
            instrument,
            signed_quantity,
            price,
        };
        for horizon in &mut self.horizons {
            horizon.pending.push_back(fill.clone());
        }
    }

    /// Mark every fill whose horizon has passed by `now_ns` to the engine's
    /// current PnL marks. The `MARKOUT_TIMER_TOKEN` tick calls it, so a fill
    /// is marked to the value in effect at the first tick at or after its
    /// horizon, and no packet pays for scoring.
    pub(crate) fn mark_to_engine(&mut self, now_ns: Timestamp, engine: &StrategyEngine) {
        self.mark(now_ns, |instrument| pnl_mark(engine, instrument));
    }

    /// A fill whose mark is invalid waits, holding the fills behind it, until
    /// the mark is valid again.
    fn mark(&mut self, now_ns: Timestamp, pnl_mark: impl Fn(&InstrumentId) -> Option<f64>) {
        for (seconds, horizon) in MARKOUT_HORIZONS_SECONDS.iter().zip(&mut self.horizons) {
            let horizon_ns = seconds * NANOS_PER_SECOND;
            while let Some(fill) = horizon.pending.front() {
                if now_ns < fill.timestamp_ns.saturating_add(horizon_ns) {
                    break;
                }
                let Some(mark) = pnl_mark(&fill.instrument) else {
                    break;
                };
                horizon.markout_quote += fill.signed_quantity * (mark - fill.price);
                horizon.pending.pop_front();
            }
        }
    }

    pub(crate) fn snapshots(&self) -> Vec<StrategyMarkoutSnapshot> {
        MARKOUT_HORIZONS_SECONDS
            .iter()
            .zip(&self.horizons)
            .map(|(seconds, horizon)| StrategyMarkoutSnapshot {
                horizon_seconds: *seconds,
                markout_quote: round_to_cents(horizon.markout_quote),
            })
            .collect()
    }
}

fn pnl_mark(engine: &StrategyEngine, instrument: &InstrumentId) -> Option<f64> {
    let signal_id = engine.pnl_mark_signals.get(instrument)?;
    let snapshot = engine.market_data.signal_snapshot(signal_id)?;
    snapshot.is_valid.then(|| snapshot.value.as_f64()).flatten()
}

/// Adding zero turns a `-0.0` from a small loss into `0.0`.
fn round_to_cents(value: f64) -> f64 {
    (value * 100.0).round() / 100.0 + 0.0
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Timestamp = NANOS_PER_SECOND;

    fn quotes(markouts: &FillMarkouts) -> Vec<f64> {
        markouts
            .snapshots()
            .into_iter()
            .map(|snapshot| snapshot.markout_quote)
            .collect()
    }

    #[test]
    fn a_fill_counts_toward_each_horizon_once_that_much_time_has_passed() {
        let instrument = InstrumentId::from("KURU.MONUSDC");
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(10 * SECOND, instrument.clone(), Side::Buy, 2.0, 100.0);
        markouts.record_fill(10 * SECOND, instrument, Side::Sell, 2.5, 10.0);

        markouts.mark(10 * SECOND + SECOND - 1, |_| Some(3.0));
        assert_eq!(quotes(&markouts), [0.0; 5]);

        // Buy 100 at 2 and sell 10 at 2.5, marked at 3: 100 - 5.
        markouts.mark(11 * SECOND, |_| Some(3.0));
        assert_eq!(quotes(&markouts), [95.0, 0.0, 0.0, 0.0, 0.0]);

        // Already marked at 1s, so the new mark only reaches 2s and 4s.
        markouts.mark(14 * SECOND, |_| Some(1.0));
        assert_eq!(quotes(&markouts), [95.0, -85.0, -85.0, 0.0, 0.0]);

        // The buy is flat at 2; the sell at 2.5 gains 5.
        markouts.mark(26 * SECOND, |_| Some(2.0));
        assert_eq!(quotes(&markouts), [95.0, -85.0, -85.0, 5.0, 5.0]);
    }

    #[test]
    fn a_fill_waits_for_a_valid_mark() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "KURU.MONUSDC".into(), Side::Sell, 1.0, 3.0);

        markouts.mark(SECOND, |_| None);
        assert_eq!(quotes(&markouts), [0.0; 5]);

        markouts.mark(SECOND + 1, |_| Some(0.9));
        assert_eq!(quotes(&markouts), [0.3, 0.0, 0.0, 0.0, 0.0]);
    }

    #[test]
    fn each_fill_is_marked_to_its_own_instrument() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "A".into(), Side::Buy, 1.0, 1.0);
        markouts.record_fill(0, "B".into(), Side::Buy, 1.0, 1.0);

        markouts.mark(SECOND, |instrument| {
            Some(if instrument.as_str() == "A" {
                1.5
            } else {
                0.75
            })
        });
        assert_eq!(quotes(&markouts), [0.25, 0.0, 0.0, 0.0, 0.0]);
    }

    #[test]
    fn markouts_are_rounded_to_cents() {
        assert_eq!(round_to_cents(1.23456), 1.23);
        assert_eq!(round_to_cents(-1.235001), -1.24);
        assert!(round_to_cents(-0.001).is_sign_positive());
    }
}
