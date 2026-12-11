//! Portfolio refresh and final shared order admission.
use super::*;

impl StrategyEngine {
    /// The same question against the engine actually applying the updates,
    /// which for a strategy in a batch run is the one it shares with the
    /// others. Only this strategy's own feeds are considered.
    pub(super) fn feeds_valid_with(&self, market_data: &MarketDataEngine) -> bool {
        if self.strategy.portfolio_policy.is_some() {
            // Traded books always gate the shared portfolio. Reference age,
            // outliers and minimum venue count gate each actor's fair value.
            return self
                .strategy
                .actors()
                .iter()
                .all(|slot| market_data.feed_is_valid(&slot.instrument));
        }
        self.feed_indices
            .in_engine(market_data)
            .iter()
            .all(|index| index.is_some_and(|index| market_data.feeds.is_valid_at(index)))
    }


    pub(super) fn observe_portfolio_packet(&mut self, packet: &MarketDataPacket) {
        if let Some(policy) = &mut self.strategy.portfolio_policy {
            for update in packet.updates() {
                if packet.updates_book_for(update.instrument()) {
                    policy.observe_book_packet(update.instrument(), packet.timestamp());
                }
            }
        }
    }

    pub(super) fn refresh_portfolio(&mut self, timestamp: Timestamp) {
        if self.strategy.portfolio_policy.is_none() {
            return;
        }
        let valid = self.feeds_valid();
        let market_data = &self.market_data;
        if let Some(policy) = &mut self.strategy.portfolio_policy {
            policy.update_midpoints(timestamp, valid, |instrument| {
                let feed = market_data.feeds.get(instrument)?;
                let (bid, ask) = (feed.best_bid()?, feed.best_ask()?);
                (bid.price > 0.0 && ask.price >= bid.price).then_some((bid.price + ask.price) * 0.5)
            });
        }
    }

    pub(crate) fn apply_order_intents(
        &mut self,
        order_intents: Vec<OrderIntent>,
        timestamp: Timestamp,
    ) -> Result<Vec<OrderRequest>, OrderManagerError> {
        let portfolio_positions = self
            .strategy
            .portfolio_policy
            .as_ref()
            .map(|_| self.strategy.positions_by_instrument().clone());
        let order_intents = if let Some(policy) = &mut self.strategy.portfolio_policy {
            policy.filter_intents(
                order_intents,
                portfolio_positions.as_ref().unwrap(),
                &self.order_manager,
            )
        } else {
            order_intents
        };
        let order_intents = self
            .cancel_recovery
            .filter_intents(order_intents, &self.order_manager);
        let order_intents = self.filter_submit_reject_policy(order_intents, timestamp);
        let order_intents =
            self.rate_limit_backoff
                .filter_intents(order_intents, timestamp, &self.order_manager);
        let order_requests = self.order_manager.apply_intents(order_intents, timestamp)?;
        if !order_requests.is_empty() {
            self.mark_resting_orders_dirty();
        }
        Ok(order_requests)
    }
}
