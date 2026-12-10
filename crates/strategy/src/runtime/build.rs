//! Strategy actor and optional portfolio construction.
use super::*;

impl StrategyRuntime {
    pub fn from_config(
        config: &StrategyConfig,
        options: &RuntimeBuildOptions,
    ) -> Result<Self, StrategyBuildError> {
        let mut state = StrategyState::waiting_for_initial_fair_value(drawdown_params_from_config(
            &config.pnl_monitor_params,
        ));
        if let Some(max_short_position) = config.max_short_position {
            state = state.with_max_short_position(max_short_position);
        }
        if let Some(trading_hours) = &config.trading_hours {
            state = state.with_trading_hours(trading_hours.clone());
        }

        let signal_ids = config
            .signals
            .iter()
            .filter_map(|signal| signal.id.clone())
            .collect::<BTreeSet<_>>();

        let global_position_projectors =
            build_global_position_projectors(&config.global_position_projectors)?;
        let mut runtime = Self::new(state);
        runtime.global_position_projectors = global_position_projectors;
        runtime.max_order_price_deviation_bps = config.max_order_price_deviation_bps.clone();
        runtime.feeds_show_own_orders = options.feeds_show_own_orders;
        for actor in &config.actors {
            runtime.add_actor(build_actor_slot(
                actor,
                &signal_ids,
                &runtime.global_position_projectors,
                options,
            )?);
        }
        if let Some(policy) = &config.portfolio_policy {
            let mut seen = BTreeSet::new();
            for actor in &config.actors {
                let valid = matches!(actor, ActorConfig::Quoter(q) if q.post_only && q.num_levels == 1
                    && q.price_change_mode == PriceChangeMode::CancelThenSubmit
                    && q.bid_valuation.is_none() && q.ask_valuation.is_none()
                    && seen.insert(q.instrument.clone()));
                if !valid {
                    return Err(StrategyBuildError::InvalidField { owner: "strategy".into(), field: "portfolio_policy",
                    message: "requires one post-only cancel_then_submit single-level Quoter per instrument, without side valuations".into() });
                }
            }
            runtime.portfolio_policy = Some(crate::portfolio::PortfolioPolicy::new(
                policy.clone(),
                seen.into_iter(),
            )?);
        }
        runtime.positions_by_instrument = starting_positions(options)?;
        runtime.starting_positions_by_instrument = runtime.positions_by_instrument.clone();
        Ok(runtime)
    }
}
