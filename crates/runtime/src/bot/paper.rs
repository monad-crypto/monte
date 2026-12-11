//! Live incoming packets, simulated native queue execution. Never builds a real venue.
use super::live::{LiveRunner, LiveRuntime, LiveVenue};
use super::*;
use monte_execution::FeeBps;
use monte_simulator::{
    MultiInstrumentOrderBookExchangeSimulator, OrderBookExchangeSimulatorConfig,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PaperSettings {
    size_steps: BTreeMap<InstrumentId, f64>,
    submit_latency_ms: u64,
    cancel_latency_ms: u64,
    fill_notification_latency_ms: i64,
    maker_fee_bps: f64,
    taker_fee_bps: f64,
    #[serde(default = "default_telemetry_max_segments")]
    telemetry_max_segments: usize,
}

fn default_telemetry_max_segments() -> usize {
    16
}

pub(super) fn run(
    config: &RuntimeConfig,
    config_path: &Path,
    prod_strategy_id: u64,
    settings: ShadowLiveSettings,
    output: RunOutput,
    registry: &SignalRegistry,
    extension: Option<ExtensionBuildInfo<'_>>,
) -> Result<String, CliError> {
    let path = env::var("MONTE_PAPER_SETTINGS").map_err(|_| {
        CliError::Usage("--paper-live requires MONTE_PAPER_SETTINGS JSON path".into())
    })?;
    let paper: PaperSettings = serde_json::from_str(&fs::read_to_string(path)?)
        .map_err(|e| CliError::Live(e.to_string()))?;
    if config.strategy.portfolio_policy.is_none() || paper.fill_notification_latency_ms < 0 {
        return Err(CliError::Usage(
            "paper mode requires portfolio_policy and nonnegative fill notification latency".into(),
        ));
    }
    fs::create_dir_all(&output.dir)?;
    let telemetry_path = output.file("portfolio.jsonl");
    println!(
        "LIVE PAPER ONLY: real incoming market data, virtual positions, native simulated fills; new flat session {}",
        output.session_id
    );
    println!("paper telemetry {}", telemetry_path.display());
    super::live::run_live(
        config,
        config_path,
        prod_strategy_id,
        settings,
        output,
        extension,
        |sink| {
            let mut options =
                crate::build_runtime_options_with_prod_strategy_id(config, prod_strategy_id)?
                    .with_feeds_show_own_orders(false);
            let mut simulators = Vec::new();
            let mut instruments = BTreeSet::new();
            let fees = FeeBps::new(paper.maker_fee_bps, paper.taker_fee_bps)
                .map_err(|e| CliError::Live(e.to_string()))?;
            for actor in &config.strategy.actors {
                let instrument = actor.instrument().clone();
                if !instrument.as_str().starts_with("HYPERLIQUID.")
                    || !instruments.insert(instrument.clone())
                {
                    return Err(CliError::Usage(
                        "paper V1 supports one Hyperliquid perpetual actor per instrument".into(),
                    ));
                }
                let step = paper.size_steps.get(&instrument).copied().ok_or_else(|| {
                    CliError::Usage(format!("paper size_steps missing {instrument}"))
                })?;
                if !step.is_finite() || step <= 0.0 {
                    return Err(CliError::Usage("paper size steps must be positive".into()));
                }
                options = options.with_order_rules(
                    instrument.clone(),
                    monte_strategy::OrderSizeRules {
                        size_units: Some(1.0 / step),
                        min_notional: 10.0,
                        min_quantity: step,
                    },
                );
                let mut cfg = OrderBookExchangeSimulatorConfig::new(
                    paper.submit_latency_ms,
                    paper.cancel_latency_ms,
                );
                cfg.fill_delta_vs_md_ms = paper.fill_notification_latency_ms;
                cfg.fees = fees;
                simulators.push((instrument, cfg));
            }
            let engine = StrategyEngine::from_config(
                &crate::markout_mark::with_markout_mark_signals(&config.strategy)?,
                &options,
                registry,
            )
            .map_err(RuntimeBuildError::from)?;
            let mut simulator = MultiInstrumentOrderBookExchangeSimulator::new(simulators)
                .map_err(|e| CliError::Live(e.to_string()))?;
            simulator.set_log_retention(false);
            let venue = PaperVenue {
                simulator,
                instruments,
                telemetry: crate::strategy_simulation::portfolio_output::PortfolioOutput::create(
                    &telemetry_path,
                )?
                .with_max_segments(paper.telemetry_max_segments)?,
                fees: 0.0,
                fills: 0,
            };
            LiveRuntime::new(
                StrategyRunner::new(engine, venue, sink),
                config,
                Duration::from_secs(3),
            )
        },
    )
}

struct PaperVenue {
    simulator: MultiInstrumentOrderBookExchangeSimulator,
    instruments: BTreeSet<InstrumentId>,
    telemetry: crate::strategy_simulation::portfolio_output::PortfolioOutput,
    fees: f64,
    fills: usize,
}

impl ExecutionVenue for PaperVenue {
    fn submit(&mut self, r: SubmitOrderRequest) -> Result<(), ExecutionError> {
        self.simulator.submit(r)
    }
    fn cancel(&mut self, r: CancelOrderRequest) -> Result<(), ExecutionError> {
        self.simulator.cancel(r)
    }
    fn poll(&mut self) -> Vec<OrderEvent> {
        self.simulator.advance_to(now_timestamp_ns());
        let events = self.simulator.poll();
        for e in &events {
            if let OrderEvent::Filled { fee_quote, .. } = e {
                self.fees += fee_quote;
                self.fills += 1;
            }
        }
        events
    }
    fn events_seen_at_their_timestamp(&self) -> bool {
        true
    }
    fn check_health(&mut self) -> Result<(), ExecutionError> {
        self.simulator.check_health()
    }
}
impl LiveVenue for PaperVenue {
    fn venue_label(&self) -> String {
        "paper-native-simulator".into()
    }
    fn is_paper(&self) -> bool {
        true
    }
    fn gas_spent_mon(&self) -> f64 {
        0.0
    }
    fn observe_state(
        &mut self,
        engine: &StrategyEngine,
        cancels: u64,
    ) -> Result<(), ExecutionError> {
        self.telemetry
            .write(
                now_timestamp_ns(),
                engine,
                self.fees,
                self.fills,
                cancels as usize,
            )
            .map_err(|e| ExecutionError::new(format!("paper telemetry failed: {e}")))
    }
    fn observe_recovery(&mut self, waiting: usize, discarded: u64, episodes: u64, draining: bool) {
        self.telemetry.set_recovery(waiting, discarded, episodes, draining);
    }
    fn observe_shutdown(
        &mut self,
        engine: &StrategyEngine,
        cancels: u64,
    ) -> Result<(), ExecutionError> {
        self.telemetry.force_next_sample();
        self.observe_state(engine, cancels)
    }
    fn on_market_data_packet(
        runner: &mut LiveRunner<Self>,
        packet: &MarketDataPacket,
    ) -> Result<Vec<StrategyEngineOrderEventCycle>, CliError> {
        if runner.venue.instruments.contains(packet.instrument()) {
            // The queue simulator shares the strategy's local receive clock.
            // Preserve source timestamps on the strategy packet and audit trail.
            let now = runner.engine.market_data.now_ns();
            let mut updates = packet.clone().into_updates();
            for update in &mut updates {
                update.set_timestamp(now);
            }
            runner
                .venue
                .simulator
                .on_market_data_packet(&MarketDataPacket::new(updates));
        }
        runner
            .poll_venue()
            .map_err(|e| CliError::Live(format!("paper packet: {e:?}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monte_actors::OrderIntent;
    use monte_core::Side;
    use monte_engine::{BookSnapshot, MarketDataUpdate};
    use monte_feed::{FeedBookLevel, TradeUpdate};
    #[test]
    fn paper_mode_rejects_secret_loading_before_reading_any_file() {
        let error = super::super::run(
            [
                "--config",
                "missing-runtime",
                "--strategy",
                "missing-strategy",
                "--paper-live",
                "--secrets-env",
                "must-not-read",
            ]
            .into_iter()
            .map(str::to_owned),
        )
        .unwrap_err();
        assert!(error.to_string().contains("does not load secrets"));
    }
    #[test]
    fn paper_wrapper_uses_native_partial_queue_fills_and_fees() {
        let instrument = InstrumentId::from("HYPERLIQUID.BTCUSDCP");
        let mut cfg = OrderBookExchangeSimulatorConfig::new(100, 100);
        cfg.fill_delta_vs_md_ms = 50;
        cfg.fees = FeeBps::new(1.5, 4.5).unwrap();
        let path =
            std::env::temp_dir().join(format!("monte-paper-test-{}.jsonl", std::process::id()));
        let mut venue = PaperVenue {
            simulator: MultiInstrumentOrderBookExchangeSimulator::new([(instrument.clone(), cfg)])
                .unwrap(),
            instruments: BTreeSet::from([instrument.clone()]),
            telemetry: crate::strategy_simulation::portfolio_output::PortfolioOutput::create(&path)
                .unwrap(),
            fees: 0.0,
            fills: 0,
        };
        let t = now_timestamp_ns() - 1_000_000_000;
        venue
            .simulator
            .on_market_data_packet(&MarketDataPacket::book_snapshot(BookSnapshot::new(
                t,
                instrument.clone(),
                vec![FeedBookLevel::aggregate(100.0, 5.0)],
                vec![FeedBookLevel::aggregate(101.0, 5.0)],
            )));
        let mut orders = OrderManager::new("test");
        let requests = orders
            .apply_intents(
                vec![OrderIntent::SubmitLimit {
                    actor_id: "q".into(),
                    instrument: instrument.clone(),
                    side: Side::Buy,
                    price: 99.0,
                    quantity: 1.0,
                    post_only: true,
                }],
                t,
            )
            .unwrap();
        venue.send_batch(&requests).unwrap();
        venue.simulator.advance_to(t + 100_000_000);
        venue
            .simulator
            .on_market_data_packet(&MarketDataPacket::single(MarketDataUpdate::trade_update(
                instrument,
                TradeUpdate::new(t + 200_000_000, Side::Sell, 98.0, 0.4),
            )));
        let events = venue.poll();
        assert!(venue.is_paper());
        assert!(events.iter().any(|e|matches!(e,OrderEvent::Filled{quantity,price,..} if (*quantity-0.4).abs()<1e-12 && *price==99.0)));
        assert_eq!(venue.fills, 1);
        assert!((venue.fees - 0.4 * 99.0 * 0.00015).abs() < 1e-12);
        std::fs::remove_file(path).ok();
    }
}
