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

/// How late a mark may be and still be this horizon's markout: a quarter of
/// the horizon, so the drift a late mark adds stays a small part of what the
/// column means, and never less than a couple of timer ticks, so ordinary
/// jitter drops nothing. A fill the PnL mark was invalid through goes
/// uncounted past this rather than being marked at whatever the price is when
/// the mark comes back, which would put minutes of drift in the 1s column.
fn mark_tolerance_ns(horizon_ns: Timestamp) -> Timestamp {
    (horizon_ns / 4).max(2 * MARKOUT_TIMER_INTERVAL_NS)
}

/// Every fill this session marked to its instrument's PnL mark signal a fixed
/// time after it, summed in the quote currency at each horizon. A fill counts
/// toward a horizon only once that much time has passed since it, and only if
/// a valid mark was there within `mark_tolerance_ns` of that point; a longer
/// horizon waits longer, so a fill the mark was briefly invalid through can
/// reach the longer horizons and not the shorter ones.
#[derive(Clone, Debug, Default)]
pub(crate) struct FillMarkouts {
    horizons: [MarkoutHorizon; MARKOUT_HORIZONS_SECONDS.len()],
}

#[derive(Clone, Debug, Default)]
struct MarkoutHorizon {
    /// Fills too recent to mark at this horizon, oldest first.
    pending: VecDeque<MarkoutFill>,
    markout_quote: f64,
    /// Fills this horizon gave up on, so the total is known to be short of
    /// the fills rather than wrong about them.
    unmarked_fills: u64,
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
    /// the mark is valid again or `mark_tolerance_ns` runs out, whichever
    /// comes first. Giving up bounds both the drift a late mark can add and
    /// how long one instrument's invalid mark holds back fills on others.
    fn mark(&mut self, now_ns: Timestamp, pnl_mark: impl Fn(&InstrumentId) -> Option<f64>) {
        for (seconds, horizon) in MARKOUT_HORIZONS_SECONDS.iter().zip(&mut self.horizons) {
            let horizon_ns = seconds * NANOS_PER_SECOND;
            let tolerance_ns = mark_tolerance_ns(horizon_ns);
            while let Some(fill) = horizon.pending.front() {
                let due_ns = fill.timestamp_ns.saturating_add(horizon_ns);
                if now_ns < due_ns {
                    break;
                }
                if now_ns > due_ns.saturating_add(tolerance_ns) {
                    horizon.unmarked_fills += 1;
                    horizon.pending.pop_front();
                    continue;
                }
                let Some(mark) = pnl_mark(&fill.instrument) else {
                    break;
                };
                horizon.markout_quote += fill.signed_quantity * (mark - fill.price);
                horizon.pending.pop_front();
            }
        }
    }

    /// Fills no horizon could mark in time, for a caller reporting coverage.
    #[cfg(test)]
    fn unmarked_fills(&self) -> Vec<u64> {
        self.horizons
            .iter()
            .map(|horizon| horizon.unmarked_fills)
            .collect()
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

    /// Score the way the timer does: every tick from `from_ns` through
    /// `to_ns`, rather than once at a time of the test's choosing, so a
    /// horizon is never judged against a scorer that was not running.
    fn tick_through(
        markouts: &mut FillMarkouts,
        from_ns: Timestamp,
        to_ns: Timestamp,
        mark: impl Fn(&InstrumentId) -> Option<f64> + Copy,
    ) {
        let mut now_ns = from_ns;
        while now_ns <= to_ns {
            markouts.mark(now_ns, mark);
            now_ns += MARKOUT_TIMER_INTERVAL_NS;
        }
    }

    #[test]
    fn a_fill_counts_toward_each_horizon_once_that_much_time_has_passed() {
        let instrument = InstrumentId::from("KURU.MONUSDC");
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(10 * SECOND, instrument.clone(), Side::Buy, 2.0, 100.0);
        markouts.record_fill(10 * SECOND, instrument, Side::Sell, 2.5, 10.0);

        tick_through(&mut markouts, 10 * SECOND, 11 * SECOND - 1, |_| Some(3.0));
        assert_eq!(quotes(&markouts), [0.0; 5]);

        // Buy 100 at 2 and sell 10 at 2.5, marked at 3: 100 - 5.
        tick_through(&mut markouts, 11 * SECOND, 11 * SECOND, |_| Some(3.0));
        assert_eq!(quotes(&markouts), [95.0, 0.0, 0.0, 0.0, 0.0]);

        // Already marked at 1s, so the new mark only reaches 2s and 4s.
        tick_through(&mut markouts, 11 * SECOND, 14 * SECOND, |_| Some(1.0));
        assert_eq!(quotes(&markouts), [95.0, -85.0, -85.0, 0.0, 0.0]);

        // The buy is flat at 2; the sell at 2.5 gains 5.
        tick_through(&mut markouts, 14 * SECOND, 26 * SECOND, |_| Some(2.0));
        assert_eq!(quotes(&markouts), [95.0, -85.0, -85.0, 5.0, 5.0]);
        assert_eq!(markouts.unmarked_fills(), [0; 5], "every horizon marked");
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

    /// A fill the PnL mark was invalid through goes uncounted at the horizons
    /// whose tolerance ran out, rather than being marked at whatever the
    /// price is when the mark comes back. The longer horizons wait longer, so
    /// they still count it.
    #[test]
    fn a_fill_the_mark_was_invalid_through_goes_uncounted_not_marked_late() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "KURU.MONUSDC".into(), Side::Buy, 2.0, 100.0);

        // The mark is invalid for the first three seconds, so the 1s and 2s
        // tolerances run out while it is gone.
        tick_through(&mut markouts, 0, 3 * SECOND - 1, |_| None);
        assert_eq!(quotes(&markouts), [0.0; 5]);

        // It comes back at 2.5, in time for 4s, 8s and 16s: 100 * (2.5 - 2).
        tick_through(&mut markouts, 3 * SECOND, 17 * SECOND, |_| Some(2.5));
        assert_eq!(
            quotes(&markouts),
            [0.0, 0.0, 50.0, 50.0, 50.0],
            "the 1s and 2s columns are short a fill, not wrong about one"
        );
        assert_eq!(markouts.unmarked_fills(), [1, 1, 0, 0, 0]);
    }

    /// An unmarkable fill is given up on rather than marked late, and so is
    /// anything queued behind it whose own window passed while it waited.
    /// The queue recovers: a later fill still marks normally.
    #[test]
    fn an_unmarkable_fill_is_given_up_on_and_does_not_wedge_the_queue() {
        let mut markouts = FillMarkouts::default();
        markouts.record_fill(0, "KURU.MONUSDC".into(), Side::Buy, 2.0, 100.0);
        markouts.record_fill(0, "CRYSTAL.MONUSDC".into(), Side::Buy, 1.0, 10.0);
        let only_crystal_marks =
            |instrument: &InstrumentId| (instrument.as_str() == "CRYSTAL.MONUSDC").then_some(1.5);

        // The KURU fill never marks, and the CRYSTAL fill behind it waits on
        // it until its own 1s window passes too, so both go uncounted.
        tick_through(&mut markouts, 0, 2 * SECOND, only_crystal_marks);
        assert_eq!(
            quotes(&markouts)[0],
            0.0,
            "neither is marked at a price from outside its window"
        );
        assert_eq!(markouts.unmarked_fills()[0], 2);

        // A later CRYSTAL fill marks normally: 10 * (1.5 - 1).
        markouts.record_fill(3 * SECOND, "CRYSTAL.MONUSDC".into(), Side::Buy, 1.0, 10.0);
        tick_through(&mut markouts, 3 * SECOND, 5 * SECOND, only_crystal_marks);
        assert_eq!(quotes(&markouts)[0], 5.0);
        assert_eq!(markouts.unmarked_fills()[0], 2, "no new fill was given up");
    }
}
