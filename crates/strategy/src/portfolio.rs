//! Shared marked-dollar inventory, causal range quotes, and conservative order reservations.
use crate::StrategyBuildError;
use monte_actors::{OrderIntent, OrderSizeRules, PortfolioQuote};
use monte_config::PortfolioPolicyConfig;
use monte_core::{BookEvent, InstrumentId, Side, Timestamp};
use monte_execution::OrderManager;
use std::collections::{BTreeMap, VecDeque};

const SECOND: f64 = 1_000_000_000.0;
const MAX_HISTORY: usize = 200_000;

pub struct PortfolioPolicy {
    pub config: PortfolioPolicyConfig,
    pub alpha_snapshot: Option<monte_config::AlphaSnapshot>,
    pub alpha_revision: u64,
    pub alpha_policy_updated_at: Option<Timestamp>,
    pub alpha_source_health: Option<(u64,bool)>,
    pub(crate) alpha_last_clock_active: bool,
    pub now: Timestamp,
    pub marks: BTreeMap<InstrumentId, f64>,
    pub(crate) histories: BTreeMap<InstrumentId, VecDeque<(Timestamp, f64)>>,
    first_seen: BTreeMap<InstrumentId, Timestamp>,
    last_book: BTreeMap<InstrumentId, Timestamp>,
    pub rejected_orders: u64,
    pub last_gate_reason: String,
    pub policy_updated_at: Option<Timestamp>,
    history_overflow: bool,
    books_valid: bool,
}

#[derive(Clone, Debug, Default)]
pub struct Exposure {
    pub net: f64,
    pub gross: f64,
    pub reserved_net: f64,
    pub reserved_gross: f64,
    pub asset_worst: BTreeMap<InstrumentId, f64>,
}

/// Distances before venue rounding. Dollar exposures use the same contemporaneous
/// midpoint marks as portfolio risk; no per-asset tick sensitivity enters pressure.
#[derive(Clone, Debug)]
pub struct ContinuousQuoteDiagnostics {
    pub net_pressure: f64,
    pub asset_pressure: f64,
    pub pressure: f64,
    pub minimum_bps: f64,
    pub base_bps: f64,
    pub bid_bps: f64,
    pub ask_bps: f64,
}

#[derive(Clone, Default)]
struct Reachable {
    intervals: BTreeMap<InstrumentId, (f64, f64)>,
}

impl Reachable {
    fn add(&mut self, instrument: &InstrumentId, side: Side, dollars: f64) {
        let interval = self.intervals.entry(instrument.clone()).or_default();
        match side {
            Side::Buy => interval.1 += dollars,
            Side::Sell => interval.0 -= dollars,
        }
    }
    fn exposure(&self) -> Exposure {
        let low: f64 = self.intervals.values().map(|(low, _)| low).sum();
        let high: f64 = self.intervals.values().map(|(_, high)| high).sum();
        let asset_worst: BTreeMap<_, _> = self
            .intervals
            .iter()
            .map(|(i, (low, high))| (i.clone(), low.abs().max(high.abs())))
            .collect();
        Exposure {
            reserved_net: low.abs().max(high.abs()),
            reserved_gross: asset_worst.values().sum(),
            asset_worst,
            ..Exposure::default()
        }
    }
}

impl PortfolioPolicy {
    /// Retain the fair-value offset, but never maintain a continuous-policy
    /// order inside the contemporaneous midpoint fee/grid minimum.
    pub fn quote_with_fair_values(
        &self,
        instrument: &InstrumentId,
        configured_tick: f64,
        rules: OrderSizeRules,
        positions: &BTreeMap<InstrumentId, f64>,
        bid_fair: Option<f64>,
        ask_fair: Option<f64>,
    ) -> (f64, PortfolioQuote) {
        let (tick, mut quote) = self.quote_with_tick(instrument, configured_tick, rules, positions);
        if self.config.continuous.is_some() && quote.valid {
            let mid = self.marks[instrument];
            let edge = (self.config.min_ticks * tick)
                .max(mid * self.config.maker_fee_bps / 10_000.0 + tick);
            if let Some(fair) = bid_fair.filter(|p| p.is_finite() && *p > 0.0) {
                let floor = (fair - mid + edge) / tick;
                let half = quote.bid_outer_ticks - quote.bid_target_ticks;
                quote.bid_target_ticks = quote.bid_target_ticks.max(floor);
                quote.bid_inner_ticks = quote.bid_inner_ticks.max(floor);
                quote.bid_outer_ticks = quote.bid_outer_ticks.max(quote.bid_target_ticks + half);
            }
            if let Some(fair) = ask_fair.filter(|p| p.is_finite() && *p > 0.0) {
                let floor = (mid + edge - fair) / tick;
                let half = quote.ask_outer_ticks - quote.ask_target_ticks;
                quote.ask_target_ticks = quote.ask_target_ticks.max(floor);
                quote.ask_inner_ticks = quote.ask_inner_ticks.max(floor);
                quote.ask_outer_ticks = quote.ask_outer_ticks.max(quote.ask_target_ticks + half);
            }
        }
        (tick, quote)
    }

    /// Validate first; a rejected update changes neither policy nor portfolio.
    pub fn update_continuous_policy(
        &mut self,
        policy: monte_config::ContinuousQuoteConfig,
    ) -> Result<(), String> {
        policy.validate()?;
        if self
            .config
            .continuous
            .as_ref()
            .is_some_and(|old| policy.version <= old.version)
        {
            return Err("quote policy version must increase".into());
        }
        self.config.continuous = Some(policy);
        self.policy_updated_at = Some(self.now);
        Ok(())
    }
    pub fn continuous_diagnostics(
        &self,
        instrument: &InstrumentId,
        tick: f64,
        positions: &BTreeMap<InstrumentId, f64>,
    ) -> Option<ContinuousQuoteDiagnostics> {
        let c = self.config.continuous.as_ref()?;
        let mid = *self.marks.get(instrument)?;
        if !mid.is_finite() || mid <= 0.0 || !tick.is_finite() || tick <= 0.0 {
            return None;
        }
        let history = self.histories.get(instrument)?;
        let low = history.iter().map(|(_, p)| *p).fold(mid, f64::min);
        let high = history.iter().map(|(_, p)| *p).fold(mid, f64::max);
        let tick_bps = tick / mid * 10_000.0;
        let range_bps = (high - low) / mid
            * 10_000.0
            * (self.config.horizon_seconds / self.config.lookback_seconds).sqrt()
            * self.config.range_multiplier;
        let minimum_bps =
            (self.config.min_ticks * tick_bps).max(self.config.maker_fee_bps + tick_bps);
        let base_bps = c.base_bps.max(range_bps);
        let net_pressure = c.net_gain * self.net(positions) / self.config.gross_budget_usd;
        let asset_pressure = c.gross_gain * positions.get(instrument).copied().unwrap_or(0.0) * mid
            / self.config.gross_budget_usd;
        let pressure = (net_pressure + asset_pressure).clamp(-c.pressure_limit, c.pressure_limit);
        let bid_bps = minimum_bps + base_bps * libm::exp(pressure);
        let ask_bps = minimum_bps + base_bps * libm::exp(-pressure);
        // Extreme/invalid market moves invalidate quoting rather than overflow or
        // silently reduce a requested distance. The emergency risk gate remains.
        if !bid_bps.is_finite() || !ask_bps.is_finite() || bid_bps.max(ask_bps) >= 5_000.0 {
            return None;
        }
        Some(ContinuousQuoteDiagnostics {
            net_pressure,
            asset_pressure,
            pressure,
            minimum_bps,
            base_bps,
            bid_bps,
            ask_bps,
        })
    }

    pub fn new(
        config: PortfolioPolicyConfig,
        instruments: impl Iterator<Item = InstrumentId>,
    ) -> Result<Self, StrategyBuildError> {
        config
            .validate()
            .map_err(|message| StrategyBuildError::InvalidField {
                owner: "strategy".into(),
                field: "portfolio_policy",
                message,
            })?;
        Ok(Self {
            config,
            alpha_snapshot: None,
            alpha_revision: 0,
            alpha_policy_updated_at: None,
            alpha_source_health: None,
            alpha_last_clock_active: false,
            policy_updated_at: None,
            now: 0,
            marks: BTreeMap::new(),
            histories: instruments.map(|i| (i, VecDeque::new())).collect(),
            first_seen: BTreeMap::new(),
            last_book: BTreeMap::new(),
            rejected_orders: 0,
            last_gate_reason: String::new(),
            history_overflow: false,
            books_valid: false,
        })
    }

    pub fn observe_book_packet(&mut self, instrument: &InstrumentId, timestamp: Timestamp) {
        if self.histories.contains_key(instrument) {
            self.last_book.insert(instrument.clone(), timestamp);
        }
    }

    pub fn update(
        &mut self,
        timestamp: Timestamp,
        books: &BTreeMap<InstrumentId, BookEvent>,
        valid: bool,
    ) {
        self.update_midpoints(timestamp, valid, |instrument| {
            let book = books.get(instrument)?;
            let (bid, ask) = (book.best_bid()?, book.best_ask()?);
            (bid.price > 0.0 && ask.price >= bid.price).then_some((bid.price + ask.price) * 0.5)
        });
    }

    pub fn update_midpoints(
        &mut self,
        timestamp: Timestamp,
        valid: bool,
        mut midpoint: impl FnMut(&InstrumentId) -> Option<f64>,
    ) {
        self.now = self.now.max(timestamp);
        self.books_valid = valid;
        let cutoff = self
            .now
            .saturating_sub((self.config.lookback_seconds * SECOND) as u64);
        for (instrument, history) in &mut self.histories {
            let mid = midpoint(instrument);
            if let Some(mid) = mid.filter(|p| p.is_finite()) {
                self.marks.insert(instrument.clone(), mid);
                self.first_seen
                    .entry(instrument.clone())
                    .or_insert(self.now);
                // Order-event cycles at the same market timestamp add no sample.
                if history.back().is_none_or(|last| last.1 != mid) {
                    history.push_back((self.now, mid));
                }
                while history.len() > 1 && history.get(1).is_some_and(|(t, _)| *t < cutoff) {
                    history.pop_front();
                }
                if history.len() > MAX_HISTORY {
                    history.pop_front();
                    self.history_overflow = true;
                }
            }
        }
    }

    pub fn ready(&self) -> bool {
        self.books_valid
            && !self.history_overflow
            && !self.histories.is_empty()
            && self.histories.keys().all(|i| {
                self.marks.contains_key(i)
                    && self.first_seen.get(i).is_some_and(|t| {
                        self.now.saturating_sub(*t) as f64 >= self.config.lookback_seconds * SECOND
                    })
                    && self.last_book.get(i).is_some_and(|t| {
                        self.now.saturating_sub(*t) as f64
                            <= self.config.max_feed_age_seconds * SECOND
                    })
            })
    }

    /// Hyperliquid permits five significant price figures, or integer prices.
    /// Keep the grid valid through the full maintained ask band as well.
    pub fn quote_with_tick(
        &self,
        instrument: &InstrumentId,
        configured_tick: f64,
        rules: OrderSizeRules,
        positions: &BTreeMap<InstrumentId, f64>,
    ) -> (f64, PortfolioQuote) {
        let mut tick = configured_tick;
        if instrument.as_str().starts_with("HYPERLIQUID.") {
            if let (Some(units), Some(&mark)) = (rules.size_units, self.marks.get(instrument)) {
                let decimal_tick = units / 1_000_000.0;
                for _ in 0..8 {
                    let quote = self.quote(instrument, tick, rules, positions);
                    // Include the actual positive valuation overlay at price-grid thresholds.
                    // Zero/disabled/expired alpha retains the original bound exactly.
                    let alpha_up=self.alpha_diagnostics(instrument,tick,positions).applied_bps.max(0.0);
                    let upper = mark * 1.002 * libm::exp(alpha_up/10_000.0) + quote.ask_outer_ticks * tick;
                    if !upper.is_finite() || upper <= 0.0 {
                        break;
                    }
                    // Exact decimal thresholds avoid platform-dependent log/pow rounding.
                    // Hyperliquid permits at most six price decimals (szDecimals >= 0).
                    let significant_tick = [
                        (10_000.0, 1.0),
                        (1_000.0, 0.1),
                        (100.0, 0.01),
                        (10.0, 0.001),
                        (1.0, 0.0001),
                        (0.1, 0.00001),
                    ]
                    .into_iter()
                    .find(|(threshold, _)| upper >= *threshold)
                    .map_or(0.000001, |(_, tick)| tick);
                    let required = decimal_tick.max(significant_tick);
                    if required <= tick * (1.0 + 1e-10) {
                        break;
                    }
                    tick = required;
                }
            }
        }
        (tick, self.quote(instrument, tick, rules, positions))
    }

    pub fn quote(
        &self,
        instrument: &InstrumentId,
        tick: f64,
        rules: OrderSizeRules,
        positions: &BTreeMap<InstrumentId, f64>,
    ) -> PortfolioQuote {
        if !self.ready() {
            return PortfolioQuote::default();
        }
        let Some(&mid) = self.marks.get(instrument) else {
            return PortfolioQuote::default();
        };
        let c = &self.config;
        let position = positions.get(instrument).copied().unwrap_or(0.0);
        let net = self.net(positions);
        let gross = self.gross(positions);
        let breach = gross > c.gross_budget_usd
            || net.abs() > c.net_limit_usd
            || positions.iter().any(|(i, q)| {
                (q * self.marks.get(i).copied().unwrap_or(0.0)).abs() > c.asset_limit_usd
            });
        let (bid, ask, bid_half, ask_half, minimum) = if let Some(continuous) = &c.continuous {
            let Some(d) = self.continuous_diagnostics(instrument, tick, positions) else {
                return PortfolioQuote::default();
            };
            let ticks_per_bps = mid / 10_000.0 / tick;
            let bid = d.bid_bps * ticks_per_bps;
            let ask = d.ask_bps * ticks_per_bps;
            let minimum = d.minimum_bps * ticks_per_bps;
            // Hysteresis follows each shifted side, independent of signed pressure.
            (bid, ask, ((bid-minimum)*continuous.band_fraction).max(1.0),
                ((ask-minimum)*continuous.band_fraction).max(1.0), minimum)
        } else {
            let history = &self.histories[instrument];
            let low = history.iter().map(|(_, p)| *p).fold(mid, f64::min);
            let high = history.iter().map(|(_, p)| *p).fold(mid, f64::max);
            let range_ticks = (high - low) / tick
                * (c.horizon_seconds / c.lookback_seconds).sqrt() * c.range_multiplier;
            let fee_floor = mid * c.maker_fee_bps / 10_000.0 / tick + 1.0;
            let base = c.target_ticks.max(range_ticks).max(fee_floor).ceil();
            let portfolio_pressure = net / c.net_limit_usd * c.net_pressure_ticks;
            let local_pressure = position * mid / c.asset_limit_usd * c.asset_pressure_ticks;
            let half = c.band_half_ticks.max(base * 0.4).ceil();
            (base + portfolio_pressure.max(0.0) + local_pressure.max(0.0),
                base + (-portfolio_pressure).max(0.0) + (-local_pressure).max(0.0),
                half, half, c.min_ticks)
        };
        let quantity = rules.on_grid((0.01 * c.gross_budget_usd / mid).min(if breach {
            position.abs()
        } else {
            f64::INFINITY
        }));
        PortfolioQuote {
            valid: true,
            quantity,
            buy_allowed: !breach || position < 0.0,
            sell_allowed: !breach || position > 0.0,
            bid_target_ticks: bid,
            ask_target_ticks: ask,
            bid_inner_ticks: (bid - bid_half).max(minimum),
            ask_inner_ticks: (ask - ask_half).max(minimum),
            bid_outer_ticks: bid + bid_half,
            ask_outer_ticks: ask + ask_half,
        }
    }

    fn net(&self, positions: &BTreeMap<InstrumentId, f64>) -> f64 {
        positions
            .iter()
            .map(|(i, q)| q * self.marks.get(i).copied().unwrap_or(0.0))
            .sum()
    }
    fn gross(&self, positions: &BTreeMap<InstrumentId, f64>) -> f64 {
        positions
            .iter()
            .map(|(i, q)| (q * self.marks.get(i).copied().unwrap_or(0.0)).abs())
            .sum()
    }
    fn reachable(
        &self,
        positions: &BTreeMap<InstrumentId, f64>,
        orders: &OrderManager,
    ) -> Reachable {
        let mut r = Reachable::default();
        for (i, mark) in &self.marks {
            let dollars = positions.get(i).copied().unwrap_or(0.0) * mark;
            r.intervals.insert(i.clone(), (dollars, dollars));
        }
        for order in orders.orders().values().filter(|o| o.is_open()) {
            // Parent and replacement are both reserved: conservative through modify races.
            let mark = self
                .marks
                .get(&order.instrument)
                .copied()
                .unwrap_or(order.price);
            r.add(
                &order.instrument,
                order.side,
                order.remaining_quantity * mark,
            );
        }
        r
    }
    pub fn exposure(
        &self,
        positions: &BTreeMap<InstrumentId, f64>,
        orders: &OrderManager,
    ) -> Exposure {
        let mut e = self.reachable(positions, orders).exposure();
        e.net = self.net(positions);
        e.gross = self.gross(positions);
        e
    }

    pub fn filter_intents(
        &mut self,
        intents: Vec<OrderIntent>,
        positions: &BTreeMap<InstrumentId, f64>,
        orders: &OrderManager,
    ) -> Vec<OrderIntent> {
        let mut reachable = self.reachable(positions, orders);
        let baseline = reachable.exposure();
        let mut accepted = Vec::new();
        for intent in intents {
            let (instrument, side, quantity, post_only) = match &intent {
                OrderIntent::SubmitLimit {
                    instrument,
                    side,
                    quantity,
                    post_only,
                    ..
                } => (instrument, *side, *quantity, *post_only),
                // Optional policy never permits IOC or native replacement; cancellations reserve nothing new.
                OrderIntent::SubmitIoc { .. } | OrderIntent::ModifyLimit { .. } => {
                    self.rejected_orders += 1;
                    continue;
                }
                _ => {
                    accepted.push(intent);
                    continue;
                }
            };
            let Some(mark) = self.marks.get(instrument) else {
                self.rejected_orders += 1;
                continue;
            };
            let mut candidate = reachable.clone();
            candidate.add(instrument, side, quantity * mark);
            let e = candidate.exposure();
            let position = positions.get(instrument).copied().unwrap_or(0.0);
            let reduces = ((side == Side::Sell && position > 0.0)
                || (side == Side::Buy && position < 0.0))
                && quantity <= position.abs() + 1e-12;
            let limit = |cap: f64, old: f64| if reduces { cap.max(old) } else { cap };
            let c = &self.config;
            let allowed = self.ready()
                && post_only
                && quantity.is_finite()
                && quantity > 0.0
                && e.reserved_gross <= limit(c.gross_budget_usd, baseline.reserved_gross) + 1e-8
                && e.reserved_net <= limit(c.net_limit_usd, baseline.reserved_net) + 1e-8
                && e.asset_worst.iter().all(|(i, value)| {
                    *value
                        <= limit(
                            c.asset_limit_usd,
                            baseline.asset_worst.get(i).copied().unwrap_or(0.0),
                        ) + 1e-8
                });
            if allowed {
                reachable = candidate;
                accepted.push(intent);
            } else {
                self.rejected_orders += 1;
                self.last_gate_reason = "portfolio capacity or unready feed".into();
            }
        }
        accepted
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_core::BookLevel;
    fn config() -> PortfolioPolicyConfig {
        serde_json::from_value(
            serde_json::json!({"gross_budget_usd":10000.0,"net_limit_usd":200.0,
            "asset_limit_usd":5000.0,"lookback_seconds":60.0,"horizon_seconds":5.0,
            "range_multiplier":0.25,"target_ticks":5.0,"min_ticks":2.0,"band_half_ticks":2.0,
            "net_pressure_ticks":10.0,"asset_pressure_ticks":2.0,"maker_fee_bps":0.0,
            "max_feed_age_seconds":30.0}),
        )
        .unwrap()
    }
    fn books(a: f64, b: f64) -> BTreeMap<InstrumentId, BookEvent> {
        [("A", a), ("B", b)]
            .into_iter()
            .map(|(i, p)| {
                (
                    i.into(),
                    BookEvent::new(
                        i,
                        vec![BookLevel::new(p - 0.1, 10.0)],
                        vec![BookLevel::new(p + 0.1, 10.0)],
                    ),
                )
            })
            .collect()
    }
    #[test]
    fn hyperliquid_grid_respects_significant_figures_and_quantity_decimals() {
        let mut policy = PortfolioPolicy::new(config(), ["A".into()].into_iter()).unwrap();
        let instrument: InstrumentId = "HYPERLIQUID.TESTUSDCP".into();
        let rules = OrderSizeRules {
            size_units: Some(100.0),
            ..OrderSizeRules::default()
        };
        let positions = BTreeMap::new();
        for (price, expected) in [
            (0.12345, 0.0001),
            (57.98, 0.001),
            (1452.0, 0.1),
            (46900.0, 1.0),
            (100000.0, 1.0),
        ] {
            policy.marks.insert(instrument.clone(), price);
            let (tick, _) = policy.quote_with_tick(&instrument, 0.0001, rules, &positions);
            assert!((tick - expected).abs() < 1e-10, "price {price}: {tick}");
        }
        policy.marks.insert(instrument.clone(), 999.0);
        assert_eq!(
            policy
                .quote_with_tick(&instrument, 0.01, rules, &positions)
                .0,
            0.1
        );
    }

    #[test]
    fn midpoint_only_refresh_preserves_full_book_policy_state() {
        let mut full =
            PortfolioPolicy::new(config(), ["A".into(), "B".into()].into_iter()).unwrap();
        let mut top = PortfolioPolicy::new(config(), ["A".into(), "B".into()].into_iter()).unwrap();
        for (t, a, b, valid) in [
            (0, 100.0, 10.0, true),
            (60_000_000_000, 101.0, 9.0, true),
            (61_000_000_000, 99.0, 11.0, false),
            (122_000_000_000, 103.0, 12.0, true),
        ] {
            let books = books(a, b);
            for i in ["A", "B"] {
                full.observe_book_packet(&i.into(), t);
                top.observe_book_packet(&i.into(), t);
            }
            full.update(t, &books, valid);
            top.update_midpoints(t, valid, |i| {
                books.get(i).and_then(|b| {
                    let (bid, ask) = (b.best_bid()?, b.best_ask()?);
                    (bid.price > 0.0 && ask.price >= bid.price)
                        .then_some((bid.price + ask.price) * 0.5)
                })
            });
            assert_eq!(full.marks, top.marks);
            assert_eq!(full.histories, top.histories);
            assert_eq!(full.ready(), top.ready());
            assert_eq!(full.now, top.now);
        }
    }

    fn ready() -> PortfolioPolicy {
        let mut p = PortfolioPolicy::new(config(), ["A".into(), "B".into()].into_iter()).unwrap();
        for t in [0, 60_000_000_000] {
            for i in ["A", "B"] {
                p.observe_book_packet(&i.into(), t);
            }
            p.update(t, &books(100.0, 10.0), true);
        }
        assert!(p.ready());
        p
    }
    fn continuous() -> monte_config::ContinuousQuoteConfig {
        monte_config::ContinuousQuoteConfig {
            version: 1,
            base_bps: 1.0,
            net_gain: 8.0,
            gross_gain: 3.0,
            pressure_limit: 4.0,
            band_fraction: 0.4,
        }
    }
    #[test]
    fn continuous_pressure_reduces_gross_from_first_dollar_and_is_symmetric() {
        let mut p = ready();
        p.update_continuous_policy(continuous()).unwrap();
        let flat = p
            .continuous_diagnostics(&"A".into(), 0.001, &BTreeMap::new())
            .unwrap();
        assert_eq!(flat.bid_bps, flat.ask_bps);
        // Net-flat offsetting inventory still favors reducing each asset.
        let positions = BTreeMap::from([("A".into(), 1.0), ("B".into(), -10.0)]);
        let d = p
            .continuous_diagnostics(&"A".into(), 0.001, &positions)
            .unwrap();
        assert_eq!(d.net_pressure, 0.0);
        assert!(d.bid_bps > flat.bid_bps && d.ask_bps < flat.ask_bps);
        let short = positions.into_iter().map(|(i, q)| (i, -q)).collect();
        let opposite = p
            .continuous_diagnostics(&"A".into(), 0.001, &short)
            .unwrap();
        assert_eq!(d.bid_bps, opposite.ask_bps);
        assert_eq!(d.ask_bps, opposite.bid_bps);
        assert!(d.ask_bps > d.minimum_bps);
    }
    #[test]
    fn continuous_net_priority_combines_opposing_pressures_instead_of_widening_both() {
        let mut p = ready();
        p.update_continuous_policy(continuous()).unwrap();
        let positions = BTreeMap::from([("A".into(), -1.0), ("B".into(), 20.0)]);
        let d = p
            .continuous_diagnostics(&"A".into(), 0.001, &positions)
            .unwrap();
        assert!(d.net_pressure > -d.asset_pressure);
        assert!(d.pressure > 0.0 && d.bid_bps > d.ask_bps);
    }
    #[test]
    fn continuous_bps_invariant_under_price_and_quantity_rescaling() {
        let mut p = ready();
        p.update_continuous_policy(continuous()).unwrap();
        let positions = BTreeMap::from([("A".into(), 1.0)]);
        let d = p
            .continuous_diagnostics(&"A".into(), 0.001, &positions)
            .unwrap();
        let mut scaled = ready();
        scaled.update_continuous_policy(continuous()).unwrap();
        scaled.marks.insert("A".into(), 10_000.0);
        scaled
            .histories
            .insert("A".into(), VecDeque::from([(0, 10_000.0)]));
        let e = scaled
            .continuous_diagnostics(&"A".into(), 0.1, &BTreeMap::from([("A".into(), 0.01)]))
            .unwrap();
        assert_eq!(d.bid_bps, e.bid_bps);
        assert_eq!(d.ask_bps, e.ask_bps);
    }
    #[test]
    fn continuous_updates_are_atomic_monotonic_and_keep_inventory_history() {
        let mut p = ready();
        let marks = p.marks.clone();
        let histories = p.histories.clone();
        p.update_continuous_policy(continuous()).unwrap();
        let mut invalid = continuous();
        invalid.version = 2;
        invalid.net_gain = f64::NAN;
        assert!(p.update_continuous_policy(invalid).is_err());
        assert!(p.update_continuous_policy(continuous()).is_err());
        assert_eq!(p.config.continuous, Some(continuous()));
        assert_eq!(p.marks, marks);
        assert_eq!(p.histories, histories);
        let mut next = continuous();
        next.version = 2;
        p.update_continuous_policy(next).unwrap();
        assert_eq!(p.policy_updated_at, Some(p.now));
    }
    #[test]
    fn continuous_floor_and_bands_remain_feasible_under_extreme_pressure() {
        let mut p = ready();
        p.config.maker_fee_bps = 1.5;
        p.update_continuous_policy(continuous()).unwrap();
        let positions = BTreeMap::from([("A".into(), 1_000.0)]);
        let d = p.continuous_diagnostics(&"A".into(), 0.001, &positions).unwrap();
        assert_eq!(d.pressure, 4.0);
        assert!(d.ask_bps > 1.6 && d.bid_bps.is_finite());
        let q = p.quote(&"A".into(), 0.001, OrderSizeRules::default(), &positions);
        assert!(q.valid && !q.buy_allowed && q.sell_allowed);
        assert!(q.bid_inner_ticks >= 16.0 && q.ask_inner_ticks >= 16.0);
        assert!(q.bid_inner_ticks < q.bid_target_ticks && q.bid_target_ticks < q.bid_outer_ticks);
        assert!(q.ask_inner_ticks < q.ask_target_ticks && q.ask_target_ticks < q.ask_outer_ticks);
    }
    #[test]
    fn midpoint_minimum_clamps_targets_and_maintenance_without_dropping_fair_offset() {
        let mut p = ready();
        p.config.maker_fee_bps = 1.5;
        p.update_continuous_policy(continuous()).unwrap();
        let positions=BTreeMap::new();
        for fair in [99.8,100.2] {
            let (tick,q)=p.quote_with_fair_values(&"A".into(),0.001,OrderSizeRules::default(),&positions,Some(fair),Some(fair));
            let edge=(2.0*tick).max(100.0*1.5/10_000.0+tick);
            assert!(fair-q.bid_target_ticks*tick<=100.0-edge+1e-10);
            assert!(fair+q.ask_target_ticks*tick>=100.0+edge-1e-10);
            assert!(fair-q.bid_inner_ticks*tick<=100.0-edge+1e-10);
            assert!(fair+q.ask_inner_ticks*tick>=100.0+edge-1e-10);
            assert!(q.bid_outer_ticks>q.bid_target_ticks && q.ask_outer_ticks>q.ask_target_ticks);
            if fair>100.0 {assert!(fair+q.ask_target_ticks*tick>100.2);} else {assert!(fair-q.bid_target_ticks*tick<99.8);}
        }
        // Distinct side valuations receive their own midpoint constraints.
        let (_,q)=p.quote_with_fair_values(&"A".into(),0.001,OrderSizeRules::default(),&positions,Some(100.2),Some(99.8));
        assert!(100.2-q.bid_target_ticks*0.001<=99.984+1e-10);
        assert!(99.8+q.ask_target_ticks*0.001>=100.016-1e-10);
    }
    fn submit(i: &str, quantity: f64, side: Side) -> OrderIntent {
        OrderIntent::SubmitLimit {
            actor_id: i.into(),
            instrument: i.into(),
            side,
            price: 100.0,
            quantity,
            post_only: true,
        }
    }
    #[test]
    fn dollar_net_cancels_across_assets_and_primary_pressure_dominates() {
        let p = ready();
        let flat = BTreeMap::new();
        let q = p.quote(&"A".into(), 0.1, OrderSizeRules::default(), &flat);
        assert_eq!(q.quantity, 1.0);
        assert_eq!(q.bid_target_ticks, 5.0);
        assert_eq!(q.bid_inner_ticks, 3.0);
        assert_eq!(q.bid_outer_ticks, 7.0);
        let hedged = BTreeMap::from([("A".into(), 1.0), ("B".into(), -10.0)]);
        let q = p.quote(&"A".into(), 0.1, OrderSizeRules::default(), &hedged);
        assert!((q.bid_target_ticks - 5.04).abs() < 1e-10);
        let long = BTreeMap::from([("A".into(), 1.0)]);
        let q = p.quote(&"A".into(), 0.1, OrderSizeRules::default(), &long);
        assert!((q.bid_target_ticks - 10.04).abs() < 1e-10);
        assert_eq!(q.ask_target_ticks, 5.0);
    }
    #[test]
    fn simultaneous_submits_and_pending_cancel_remain_reserved() {
        let mut p = ready();
        let flat = BTreeMap::new();
        let mut orders = OrderManager::new("test");
        let intents = p.filter_intents(
            vec![
                submit("A", 1.0, Side::Buy),
                submit("A", 1.0, Side::Buy),
                submit("B", 1.0, Side::Buy),
            ],
            &flat,
            &orders,
        );
        assert_eq!(intents.len(), 2); // $200 net, third order would cross the cap.
        orders.apply_intents(intents, 60_000_000_000).unwrap();
        orders
            .apply_intents(
                vec![OrderIntent::Cancel {
                    actor_id: "A".into(),
                    instrument: "A".into(),
                    side: Side::Buy,
                }],
                60_000_000_001,
            )
            .unwrap();
        assert_eq!(p.exposure(&flat, &orders).reserved_net, 200.0);
        assert!(
            p.filter_intents(vec![submit("B", 1.0, Side::Buy)], &flat, &orders)
                .is_empty()
        );
    }
    #[test]
    fn opposing_orders_do_not_cancel_risk_and_price_breaches_only_allow_reduction() {
        let mut p = ready();
        p.config.net_limit_usd = 1000.0;
        p.config.gross_budget_usd = 1000.0;
        let flat = BTreeMap::new();
        let orders = OrderManager::new("test");
        let intents = p.filter_intents(
            vec![submit("A", 6.0, Side::Buy), submit("B", 60.0, Side::Sell)],
            &flat,
            &orders,
        );
        assert_eq!(intents.len(), 1); // Not zero risk: either side may fill without the other.
        let long = BTreeMap::from([("A".into(), 20.0)]);
        let q = p.quote(&"A".into(), 0.1, OrderSizeRules::default(), &long);
        assert!(!q.buy_allowed && q.sell_allowed);
        assert_eq!(
            p.filter_intents(vec![submit("A", 1.0, Side::Sell)], &long, &orders)
                .len(),
            1
        );
        assert!(
            p.filter_intents(vec![submit("A", 1.0, Side::Buy)], &long, &orders)
                .is_empty()
        );
    }
    #[test]
    fn range_is_causal_and_stale_books_stop_quotes() {
        let mut p = ready();
        let positions = BTreeMap::new();
        let before = p.quote(&"A".into(), 0.1, OrderSizeRules::default(), &positions);
        p.observe_book_packet(&"A".into(), 61_000_000_000);
        p.update(61_000_000_000, &books(120.0, 10.0), true);
        let after = p.quote(&"A".into(), 0.1, OrderSizeRules::default(), &positions);
        assert!(after.bid_target_ticks > before.bid_target_ticks);
        p.update(100_000_000_000, &books(120.0, 10.0), true);
        assert!(!p.ready());
        assert!(
            !p.quote(&"A".into(), 0.1, OrderSizeRules::default(), &positions)
                .valid
        );
    }
}
