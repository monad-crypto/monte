//! The per-market book the engine checkpoints.
//!
//! Perpl keys orders by `(account_id, order_id)` and keeps the side and order
//! type of recently expired orders, because a later change request names an
//! order that no longer rests and carries neither of its own.
use super::*;

#[derive(Clone, Default)]
pub(super) struct PerplMarketState {
    pub(super) market_id: u64,
    pub(super) orders: HashMap<OrderKey, ActiveOrder>,
    pub(super) expired_orders: HashMap<OrderKey, ExpiredOrderAttrs>,
    pub(super) next_queue_sequence: u64,
    pub(super) last_position: Option<PersistedPosition>,
}

/// Every configured market's book, in config order.
#[derive(Clone, Default)]
pub(super) struct PerplState {
    pub(super) markets: Vec<PerplMarketState>,
}

impl PerplState {
    pub(super) fn by_id(&self, market_id: u64) -> Option<&PerplMarketState> {
        self.markets
            .iter()
            .find(|market| market.market_id == market_id)
    }

    /// The side and order type a change request implies, which the request
    /// itself does not carry: from the resting order, else from one that
    /// expired recently enough to still be remembered.
    pub(super) fn order_change_book_attrs(
        &self,
        request: &OrderRequest,
        order_id: u64,
    ) -> Option<(OrderType, BookSide)> {
        if let Some(side) = request.order_type.side() {
            return Some((request.order_type, side));
        }
        if request.order_type != OrderType::Change {
            return None;
        }
        let market = self.by_id(request.perp_id)?;
        let key = OrderKey::new(request.account_id, order_id);
        if let Some(order) = market.orders.get(&key) {
            return Some((order.order_type, order.side));
        }
        market
            .expired_orders
            .get(&key)
            .map(|attrs| (attrs.order_type, attrs.side))
    }

    /// The earliest block at which some resting order expires, after `after`.
    pub(super) fn next_expiry_after(&self, after: u64) -> Option<u64> {
        self.markets
            .iter()
            .flat_map(|market| market.orders.values())
            .filter_map(|order| order.expiry_block)
            .filter(|block| *block > after)
            .min()
    }
}
