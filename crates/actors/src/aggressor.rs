use algo_mm_core::{ActorId, Side};

use crate::helpers::{
    executable_buy, executable_sell, order_quantity, side_allowed, skewed_edges, tradable,
};
use crate::{Actor, ActorContext, ActorParams, OrderIntent};

#[derive(Clone, Debug, PartialEq)]
pub struct Aggressor {
    params: ActorParams,
}

impl Aggressor {
    pub fn new(params: ActorParams) -> Self {
        Self { params }
    }
}

impl Actor for Aggressor {
    fn id(&self) -> &ActorId {
        &self.params.id
    }

    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.mode.allows_only_cancels() {
            return Vec::new();
        }

        let Some(fair_value) = ctx.fair_value_number() else {
            return Vec::new();
        };

        let edges = skewed_edges(&self.params, ctx.instrument_position, ctx.global_position);
        // An IOC the venue has not answered can still fill. Entering stops at
        // iterations_max_with_inflights of the position plus that side's
        // in-flight quantity (local and global), and a reduce-only size counts
        // it in full, so a burst of IOCs sent before the first fill arrives
        // cannot carry the position past the limit, or past flat.
        let buy_in_flight = ctx.in_flight_ioc.buy;
        let sell_in_flight = -ctx.in_flight_ioc.sell;
        let buy_limit = fair_value * (1.0 - edges.buy_edge_bps / 10_000.0);
        let sell_limit = fair_value * (1.0 + edges.sell_edge_bps / 10_000.0);
        let mut intents = Vec::new();

        if side_allowed(
            Side::Buy,
            &self.params,
            ctx.mode,
            ctx.instrument_position,
            ctx.global_position,
            buy_in_flight,
        ) && let Some((price, quantity)) = executable_buy(
            &ctx.book.asks,
            buy_limit,
            ctx.tick_size,
            self.params.quantity,
        ) {
            intents.push(OrderIntent::SubmitIoc {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                side: Side::Buy,
                limit_price: price,
                quantity: tradable(
                    order_quantity(
                        Side::Buy,
                        quantity,
                        ctx.mode,
                        ctx.instrument_position + buy_in_flight,
                        &ctx.order_rules,
                    ),
                    price,
                    &ctx.order_rules,
                ),
            });
        }

        if side_allowed(
            Side::Sell,
            &self.params,
            ctx.mode,
            ctx.instrument_position,
            ctx.global_position,
            sell_in_flight,
        ) && let Some((price, quantity)) = executable_sell(
            &ctx.book.bids,
            sell_limit,
            ctx.tick_size,
            self.params.quantity,
        ) {
            intents.push(OrderIntent::SubmitIoc {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                side: Side::Sell,
                limit_price: price,
                quantity: tradable(
                    order_quantity(
                        Side::Sell,
                        quantity,
                        ctx.mode,
                        ctx.instrument_position + sell_in_flight,
                        &ctx.order_rules,
                    ),
                    price,
                    &ctx.order_rules,
                ),
            });
        }
        intents
            .into_iter()
            .filter(|intent| match intent {
                OrderIntent::SubmitIoc { quantity, .. } => *quantity > 0.0,
                _ => true,
            })
            .collect()
    }

    fn on_signal_valid_update(&self, _ctx: &ActorContext) -> Vec<OrderIntent> {
        Vec::new()
    }
}
