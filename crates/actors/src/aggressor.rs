use algo_mm_core::{ActorId, Side};

use crate::helpers::{
    clipped_quantity, executable_buy, executable_sell, side_allowed, skewed_edges,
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
        // An IOC the venue has not answered can still fill, so each side's
        // limit and reduce-only size count it as filled: a burst of IOCs sent
        // before the first fill arrives cannot carry the position past
        // iterations_max, or past flat when reducing.
        let buy_position = ctx.instrument_position + ctx.in_flight_ioc.buy;
        let sell_position = ctx.instrument_position - ctx.in_flight_ioc.sell;
        let buy_limit = fair_value * (1.0 - edges.buy_edge_bps / 10_000.0);
        let sell_limit = fair_value * (1.0 + edges.sell_edge_bps / 10_000.0);
        let mut intents = Vec::new();

        if side_allowed(
            Side::Buy,
            &self.params,
            ctx.mode,
            buy_position,
            ctx.global_position,
        ) && let Some((price, quantity)) =
            executable_buy(&ctx.book.asks, buy_limit, self.params.quantity)
        {
            intents.push(OrderIntent::SubmitIoc {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                side: Side::Buy,
                limit_price: price,
                quantity: clipped_quantity(Side::Buy, quantity, ctx.mode, buy_position),
            });
        }

        if side_allowed(
            Side::Sell,
            &self.params,
            ctx.mode,
            sell_position,
            ctx.global_position,
        ) && let Some((price, quantity)) =
            executable_sell(&ctx.book.bids, sell_limit, self.params.quantity)
        {
            intents.push(OrderIntent::SubmitIoc {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                side: Side::Sell,
                limit_price: price,
                quantity: clipped_quantity(Side::Sell, quantity, ctx.mode, sell_position),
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
