//! Portfolio refresh and final shared order admission.
use super::*;

impl StrategyEngine {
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
        let books = self.actor_books();
        let valid = self.feeds_valid();
        if let Some(policy) = &mut self.strategy.portfolio_policy {
            policy.update(timestamp, &books, valid);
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
