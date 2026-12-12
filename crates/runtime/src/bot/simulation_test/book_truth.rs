//! Per-packet book-truth oracle for the live-bot simulation.
//!
//! After every packet applied by `LiveRuntime`, every instrument's feed in the
//! strategy's `MarketDataEngine` must either:
//! - be marked invalid (`!feed.is_valid()`), or
//! - match the market's true public book at that packet's source timestamp
//!   (including trade impact on leading-trade venues), with strictly ordered,
//!   positive, finite, uncrossed levels.

use super::market::{Book, MarketEvent, MarketEventKind};
use super::*;
use monte_core::Side;
use std::collections::BTreeMap;

/// Matches `TRADE_IMPACT_QTY_EPSILON` in `monte_feed`.
const TRADE_IMPACT_QTY_EPSILON: f64 = 1e-12;
const PRICE_TOLERANCE: f64 = 1e-12;
const QTY_TOLERANCE: f64 = 1e-9;

/// Precomputed un-faulted book truth for every instrument and market event.
pub(super) struct BookTruthOracle {
    /// Per instrument: `(at_ns, is_trade)` -> expected book after that event.
    truth: BTreeMap<InstrumentId, BTreeMap<(u64, bool), Book>>,
    /// The expected book as of the most recent packet applied in the current
    /// process, per instrument.
    last_expected: BTreeMap<InstrumentId, (u64, Book)>,
    /// Packet handed to `SimVenue::on_market_data_packet`, waiting to be
    /// verified once `StrategyRunner` finishes applying it (checked on the
    /// next packet or at process end).
    pending: Option<(InstrumentId, u64, bool)>,
    process: usize,
    violations: Vec<String>,
}

impl BookTruthOracle {
    pub(super) fn new(market: &[MarketEvent]) -> Self {
        let mut truth: BTreeMap<InstrumentId, BTreeMap<(u64, bool), Book>> = BTreeMap::new();
        let mut current: BTreeMap<InstrumentId, Book> = BTreeMap::new();

        for event in market {
            let instrument = InstrumentId::from(event.instrument);
            match &event.kind {
                MarketEventKind::Book(book) => {
                    current.insert(instrument.clone(), book.clone());
                    truth
                        .entry(instrument)
                        .or_default()
                        .insert((event.at_ns, false), book.clone());
                }
                MarketEventKind::Trade {
                    side,
                    price,
                    quantity,
                } => {
                    let mut book = current.get(&instrument).cloned().unwrap_or(Book {
                        bids: Vec::new(),
                        asks: Vec::new(),
                    });
                    if SourceExchange::from_instrument(&instrument).trades_lead_the_book() {
                        apply_trade_impact(&mut book, *side, *price, *quantity);
                    }
                    current.insert(instrument.clone(), book.clone());
                    truth
                        .entry(instrument)
                        .or_default()
                        .insert((event.at_ns, true), book);
                }
            }
        }

        Self {
            truth,
            last_expected: BTreeMap::new(),
            pending: None,
            process: 0,
            violations: Vec::new(),
        }
    }

    pub(super) fn begin_process(&mut self, process: usize) {
        self.process = process;
        self.last_expected.clear();
        self.pending = None;
    }

    pub(super) fn violations(&self) -> &[String] {
        &self.violations
    }

    /// Called right before `packet` is applied: verify the previously queued
    /// packet (now applied to `market_data`), then queue `packet` for the next
    /// check.
    pub(super) fn before_packet(
        &mut self,
        market_data: &MarketDataEngine,
        packet: &MarketDataPacket,
    ) {
        self.flush_pending(market_data);
        let is_trade = packet
            .updates()
            .iter()
            .any(|update| update.as_trade_update().is_some());
        self.pending = Some((packet.instrument().clone(), packet.timestamp(), is_trade));
    }

    /// Verify the last queued packet once it has been applied to `market_data`.
    pub(super) fn flush_pending(&mut self, market_data: &MarketDataEngine) {
        if let Some((instrument, packet_ts, is_trade)) = self.pending.take() {
            self.on_packet_applied(market_data, &instrument, packet_ts, is_trade);
        }
    }

    /// Verify every feed in `market_data` right after a packet for `instrument`
    /// with source timestamp `packet_ts` was applied.
    pub(super) fn on_packet_applied(
        &mut self,
        market_data: &MarketDataEngine,
        instrument: &InstrumentId,
        packet_ts: u64,
        is_trade: bool,
    ) {
        if let Some(expected) = self.lookup_truth(instrument, packet_ts, is_trade) {
            self.last_expected
                .insert(instrument.clone(), (packet_ts, expected));
        } else {
            self.violations.push(format!(
                "process {} {instrument} at {packet_ts} (trade={is_trade}): no market truth entry",
                self.process
            ));
            return;
        }

        for (inst, feed) in market_data.feeds.iter() {
            if !market_data.feed_is_valid(inst) {
                continue;
            }
            let actual_bids: Vec<(f64, f64)> = feed
                .buy_book()
                .levels()
                .iter()
                .map(|level| (level.price, level.quantity()))
                .collect();
            let actual_asks: Vec<(f64, f64)> = feed
                .sell_book()
                .levels()
                .iter()
                .map(|level| (level.price, level.quantity()))
                .collect();

            if let Some(err) = check_book_structure(&actual_bids, &actual_asks) {
                self.violations.push(format!(
                    "process {} {inst} valid at packet {instrument}@{packet_ts}: {err}",
                    self.process
                ));
                continue;
            }

            let Some((expected_ts, expected)) = self.last_expected.get(inst) else {
                self.violations.push(format!(
                    "process {} {inst} marked valid at packet {instrument}@{packet_ts} before any packet applied",
                    self.process
                ));
                continue;
            };

            if let Some(diff) = diff_side("bids", &actual_bids, &expected.bids) {
                self.violations.push(format!(
                    "process {} {inst} (book@{expected_ts}, trigger {instrument}@{packet_ts} trade={is_trade}): {diff}",
                    self.process
                ));
            }
            if let Some(diff) = diff_side("asks", &actual_asks, &expected.asks) {
                self.violations.push(format!(
                    "process {} {inst} (book@{expected_ts}, trigger {instrument}@{packet_ts} trade={is_trade}): {diff}",
                    self.process
                ));
            }
        }
    }

    fn lookup_truth(&self, instrument: &InstrumentId, packet_ts: u64, is_trade: bool) -> Option<Book> {
        let timeline = self.truth.get(instrument)?;
        if let Some(book) = timeline.get(&(packet_ts, is_trade)) {
            return Some(book.clone());
        }
        // Fallback: latest truth at or before `(packet_ts, is_trade)`.
        timeline
            .range(..=(packet_ts, is_trade))
            .next_back()
            .map(|(_, book)| book.clone())
    }
}

fn apply_trade_impact(book: &mut Book, aggressor_side: Side, price: f64, size: f64) {
    if size <= 0.0 {
        return;
    }
    // CrossingEvidence::Trade removes bids strictly above `price` and asks strictly below `price`.
    book.bids.retain(|(p, _)| *p <= price);
    book.asks.retain(|(p, _)| *p >= price);

    let levels = match aggressor_side {
        Side::Buy => &mut book.asks,
        Side::Sell => &mut book.bids,
    };
    if let Some(index) = levels
        .iter()
        .position(|(p, _)| (*p - price).abs() <= PRICE_TOLERANCE)
    {
        let remaining = levels[index].1 - size;
        if remaining <= TRADE_IMPACT_QTY_EPSILON {
            levels.remove(index);
        } else {
            levels[index].1 = remaining;
        }
    }
}

fn check_book_structure(bids: &[(f64, f64)], asks: &[(f64, f64)]) -> Option<String> {
    for (side, levels) in [("bids", bids), ("asks", asks)] {
        for (idx, &(price, qty)) in levels.iter().enumerate() {
            if !price.is_finite() || price <= 0.0 || !qty.is_finite() || qty <= 0.0 {
                return Some(format!(
                    "{side}[{idx}] has non-positive/non-finite level ({price}, {qty})"
                ));
            }
        }
    }
    for pair in bids.windows(2) {
        if pair[0].0 <= pair[1].0 {
            return Some(format!(
                "bids not strictly descending: {} <= {}",
                pair[0].0, pair[1].0
            ));
        }
    }
    for pair in asks.windows(2) {
        if pair[0].0 >= pair[1].0 {
            return Some(format!(
                "asks not strictly ascending: {} >= {}",
                pair[0].0, pair[1].0
            ));
        }
    }
    if let (Some(&(best_bid, _)), Some(&(best_ask, _))) = (bids.first(), asks.first())
        && best_bid >= best_ask
    {
        return Some(format!(
            "valid feed is crossed: best_bid {best_bid} >= best_ask {best_ask}"
        ));
    }
    None
}

fn diff_side(side: &str, actual: &[(f64, f64)], expected: &[(f64, f64)]) -> Option<String> {
    if actual.len() != expected.len() {
        return Some(format!(
            "{side} level count {} != expected {}: actual={actual:?} expected={expected:?}",
            actual.len(),
            expected.len()
        ));
    }
    for (idx, ((ap, aq), (ep, eq))) in actual.iter().zip(expected.iter()).enumerate() {
        if (ap - ep).abs() > PRICE_TOLERANCE || (aq - eq).abs() > QTY_TOLERANCE {
            return Some(format!(
                "{side}[{idx}] mismatch: actual=({ap}, {aq}) expected=({ep}, {eq})"
            ));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_engine::{BookSnapshot, MarketDataUpdate};
    use monte_feed::FeedBookLevel;

    #[test]
    fn checked_in_scenarios_pass_book_truth_and_determinism() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/bot/simulation_test/scenarios");
        let mut entries: Vec<_> = fs::read_dir(&dir)
            .expect("scenarios directory exists")
            .map(|entry| entry.expect("dir entry").path())
            .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("json"))
            .collect();
        entries.sort();
        assert!(!entries.is_empty());
        for path in entries {
            let plan = load_plan(&path);
            check(&plan, true).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        }
    }

    #[test]
    fn detects_drifted_book_when_feed_is_valid_and_allows_invalid_feed() {
        let t0 = 1_800_000_000_000_000_000;
        let market = vec![MarketEvent {
            at_ns: t0,
            instrument: super::super::plan::TRADED,
            kind: MarketEventKind::Book(Book {
                bids: vec![(0.025, 1000.0)],
                asks: vec![(0.026, 1000.0)],
            }),
        }];
        let traded = InstrumentId::from(super::super::plan::TRADED);
        let graph =
            monte_signals::SignalGraph::from_configs(&[], &SignalRegistry::with_builtins())
                .expect("empty graph");
        let mut engine = MarketDataEngine::new(graph, [traded.clone()]);
        let mut oracle = BookTruthOracle::new(&market);
        oracle.begin_process(0);

        // Apply a wrong book while the feed is marked valid -> oracle must catch it.
        engine.on_packet(MarketDataPacket::new(vec![
            MarketDataUpdate::book_snapshot(BookSnapshot::new(
                t0,
                traded.as_str(),
                vec![FeedBookLevel::aggregate(0.025, 999.0)],
                vec![FeedBookLevel::aggregate(0.026, 1000.0)],
            )),
        ]));
        oracle.on_packet_applied(&engine, &traded, t0, false);
        assert_eq!(oracle.violations().len(), 1);
        assert!(oracle.violations()[0].contains("bids[0] mismatch"));

        // Mark the feed invalid (crossed) -> oracle must allow it.
        let mut oracle_invalid = BookTruthOracle::new(&market);
        oracle_invalid.begin_process(0);
        engine.on_packet(MarketDataPacket::new(vec![
            MarketDataUpdate::book_snapshot(BookSnapshot::new(
                t0,
                traded.as_str(),
                vec![FeedBookLevel::aggregate(0.026, 1000.0)],
                vec![FeedBookLevel::aggregate(0.025, 1000.0)],
            )),
        ]));
        assert!(!engine.feed_is_valid(&traded));
        oracle_invalid.on_packet_applied(&engine, &traded, t0, false);
        assert!(oracle_invalid.violations().is_empty());
    }

    #[test]
    fn verifies_leading_trade_impact_on_book_truth() {
        let t0 = 1_800_000_000_000_000_000;
        let market = vec![
            MarketEvent {
                at_ns: t0,
                instrument: super::super::plan::TRADED,
                kind: MarketEventKind::Book(Book {
                    bids: vec![(0.025, 1000.0)],
                    asks: vec![(0.026, 1000.0), (0.027, 500.0)],
                }),
            },
            MarketEvent {
                at_ns: t0,
                instrument: super::super::plan::TRADED,
                kind: MarketEventKind::Trade {
                    side: Side::Buy,
                    price: 0.026,
                    quantity: 400.0,
                },
            },
        ];
        let traded = InstrumentId::from(super::super::plan::TRADED);
        let graph =
            monte_signals::SignalGraph::from_configs(&[], &SignalRegistry::with_builtins())
                .expect("empty graph");
        let mut engine = MarketDataEngine::new(graph, [traded.clone()]);
        let mut oracle = BookTruthOracle::new(&market);
        oracle.begin_process(0);

        engine.on_packet(MarketDataPacket::new(vec![
            MarketDataUpdate::book_snapshot(BookSnapshot::new(
                t0,
                traded.as_str(),
                vec![FeedBookLevel::aggregate(0.025, 1000.0)],
                vec![
                    FeedBookLevel::aggregate(0.026, 1000.0),
                    FeedBookLevel::aggregate(0.027, 500.0),
                ],
            )),
        ]));
        oracle.on_packet_applied(&engine, &traded, t0, false);
        assert!(oracle.violations().is_empty());

        engine.on_packet(MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
            traded.as_str(),
            monte_feed::TradeUpdate::new(t0, Side::Buy, 0.026, 400.0),
        )]));
        oracle.on_packet_applied(&engine, &traded, t0, true);
        assert!(
            oracle.violations().is_empty(),
            "unexpected violations: {:?}",
            oracle.violations()
        );
    }
}
