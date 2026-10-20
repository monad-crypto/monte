use algo_mm_core::{ActorId, Side};

use crate::helpers::{
    clipped_quantity, edge_bps, round_down_to_tick, round_up_to_tick, side_allowed, skewed_edges,
};
use crate::{
    Actor, ActorContext, ActorOrderEvent, ActorOrderEventKind, ActorOrderStatus, ActorParams,
    OrderIntent, RestingOrder,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum QuoterPriceChangeMode {
    CancelThenSubmit,
    #[default]
    CancelAndSubmit,
    SubmitThenCancel,
    Modify,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Quoter {
    params: ActorParams,
    prop_maintain: f64,
    prop_improve: f64,
    price_change_mode: QuoterPriceChangeMode,
    post_only: bool,
}

impl Quoter {
    pub fn new(params: ActorParams, prop_maintain: f64) -> Self {
        Self::with_price_change_mode_and_post_only(
            params,
            prop_maintain,
            QuoterPriceChangeMode::CancelAndSubmit,
            false,
        )
    }

    pub fn with_price_change_mode(
        params: ActorParams,
        prop_maintain: f64,
        price_change_mode: QuoterPriceChangeMode,
    ) -> Self {
        Self::with_price_change_mode_and_post_only(params, prop_maintain, price_change_mode, false)
    }

    pub fn with_price_change_mode_and_post_only(
        params: ActorParams,
        prop_maintain: f64,
        price_change_mode: QuoterPriceChangeMode,
        post_only: bool,
    ) -> Self {
        Self::with_price_change_mode_prop_improve_and_post_only(
            params,
            prop_maintain,
            0.0,
            price_change_mode,
            post_only,
        )
    }

    pub fn with_price_change_mode_prop_improve_and_post_only(
        params: ActorParams,
        prop_maintain: f64,
        prop_improve: f64,
        price_change_mode: QuoterPriceChangeMode,
        post_only: bool,
    ) -> Self {
        Self {
            params,
            prop_maintain,
            prop_improve,
            price_change_mode,
            post_only,
        }
    }
}

impl Actor for Quoter {
    fn id(&self) -> &ActorId {
        &self.params.id
    }

    fn on_signal_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.mode.allows_only_cancels() {
            return self.cancel_all();
        }

        let Some(fair_value) = ctx.fair_value_number() else {
            return self.cancel_all();
        };

        let mut intents = Vec::new();
        let edges = skewed_edges(&self.params, ctx.instrument_position, ctx.global_position);

        if side_allowed(
            Side::Buy,
            &self.params,
            ctx.mode,
            ctx.instrument_position,
            ctx.global_position,
        ) {
            let price = round_down_to_tick(
                fair_value * (1.0 - edges.buy_edge_bps / 10_000.0),
                ctx.tick_size,
            );
            let quantity = clipped_quantity(
                Side::Buy,
                self.params.quantity,
                ctx.mode,
                ctx.instrument_position,
            );
            self.sync_limit_side(
                ctx,
                Side::Buy,
                price,
                quantity,
                edges.buy_edge_bps,
                &mut intents,
            );
        } else {
            self.cancel_side(ctx, Side::Buy, &mut intents);
        }

        if side_allowed(
            Side::Sell,
            &self.params,
            ctx.mode,
            ctx.instrument_position,
            ctx.global_position,
        ) {
            let price = round_up_to_tick(
                fair_value * (1.0 + edges.sell_edge_bps / 10_000.0),
                ctx.tick_size,
            );
            let quantity = clipped_quantity(
                Side::Sell,
                self.params.quantity,
                ctx.mode,
                ctx.instrument_position,
            );
            self.sync_limit_side(
                ctx,
                Side::Sell,
                price,
                quantity,
                edges.sell_edge_bps,
                &mut intents,
            );
        } else {
            self.cancel_side(ctx, Side::Sell, &mut intents);
        }

        intents
    }

    fn on_signal_valid_update(&self, ctx: &ActorContext) -> Vec<OrderIntent> {
        if ctx.fair_value.is_valid {
            Vec::new()
        } else {
            self.cancel_all()
        }
    }

    fn on_order_event(&self, ctx: &ActorContext, event: &ActorOrderEvent) -> Vec<OrderIntent> {
        match event.event {
            ActorOrderEventKind::Accepted
                if self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel =>
            {
                let intents = self.cancel_other_orders_after_ack(ctx, event);
                if intents.is_empty() {
                    self.on_signal_update(ctx)
                } else {
                    intents
                }
            }
            ActorOrderEventKind::Accepted => self.on_signal_update(ctx),
            ActorOrderEventKind::CancelAccepted
                if matches!(
                    self.price_change_mode,
                    QuoterPriceChangeMode::CancelThenSubmit
                        | QuoterPriceChangeMode::SubmitThenCancel
                ) =>
            {
                self.on_signal_update(ctx)
            }
            _ => Vec::new(),
        }
    }
}

impl Quoter {
    fn cancel_all(&self) -> Vec<OrderIntent> {
        vec![OrderIntent::CancelAllForActor {
            actor_id: self.params.id.clone(),
            instrument: self.params.instrument.clone(),
        }]
    }

    fn sync_limit_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        desired_price: f64,
        desired_quantity: f64,
        submit_edge_bps: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        if desired_quantity <= 0.0 {
            self.cancel_side(ctx, side, intents);
            return;
        }

        if self.price_change_mode == QuoterPriceChangeMode::SubmitThenCancel {
            if let Some(desired_order) =
                desired_resting_order(ctx, side, desired_price, desired_quantity)
            {
                if replacement_is_live(desired_order.status) {
                    self.cancel_stale_orders(ctx, side, desired_price, desired_quantity, intents);
                }
                return;
            }
            if has_pending_submit(ctx, side) {
                return;
            }
        }

        let resting = preferred_resting_order(&ctx.resting_orders, side);
        let Some(resting) = resting else {
            self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
            return;
        };
        if resting.status == ActorOrderStatus::PendingSubmit && !ctx.can_cancel_pending_submit {
            return;
        }

        let Some(fair_value) = ctx.fair_value_number() else {
            self.cancel_side(ctx, side, intents);
            return;
        };

        let resting_edge_bps = edge_bps(side, resting.price, fair_value);
        let cancel_outward_edge_bps = submit_edge_bps * (1.0 - self.prop_maintain);
        let cancel_inward_edge_bps = submit_edge_bps * (1.0 + self.prop_improve);
        if resting_edge_bps < cancel_outward_edge_bps
            || (resting_edge_bps > cancel_inward_edge_bps
                && improves_quote(side, resting.price, desired_price))
            || resting.quantity > desired_quantity
        {
            self.reprice_side(ctx, side, desired_price, desired_quantity, intents);
        }
    }

    fn cancel_side(&self, ctx: &ActorContext, side: Side, intents: &mut Vec<OrderIntent>) {
        if ctx.resting_orders.iter().any(|order| {
            order.side == side
                && cancelable_resting_status(order.status, ctx.can_cancel_pending_submit)
        }) {
            intents.push(OrderIntent::Cancel {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                side,
            });
        }
    }

    fn reprice_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        desired_price: f64,
        desired_quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        match self.price_change_mode {
            QuoterPriceChangeMode::CancelThenSubmit => {
                intents.push(OrderIntent::Cancel {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    side,
                });
            }
            QuoterPriceChangeMode::CancelAndSubmit => {
                intents.push(OrderIntent::Cancel {
                    actor_id: self.params.id.clone(),
                    instrument: self.params.instrument.clone(),
                    side,
                });
                self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
            }
            QuoterPriceChangeMode::SubmitThenCancel => {
                self.submit_limit_side(ctx, side, desired_price, desired_quantity, intents);
            }
            QuoterPriceChangeMode::Modify => {
                if self.post_only && post_only_price_crosses_book(ctx, side, desired_price) {
                    intents.push(OrderIntent::Cancel {
                        actor_id: self.params.id.clone(),
                        instrument: self.params.instrument.clone(),
                        side,
                    });
                } else {
                    intents.push(OrderIntent::ModifyLimit {
                        actor_id: self.params.id.clone(),
                        instrument: self.params.instrument.clone(),
                        side,
                        price: desired_price,
                        quantity: desired_quantity,
                    });
                }
            }
        }
    }

    fn cancel_stale_orders(
        &self,
        ctx: &ActorContext,
        side: Side,
        desired_price: f64,
        desired_quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        for order in ctx.resting_orders.iter().filter(|order| {
            order.side == side
                && !same_quote(order, desired_price, desired_quantity)
                && cancelable_resting_status(order.status, ctx.can_cancel_pending_submit)
        }) {
            intents.push(OrderIntent::CancelOrder {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                client_order_id: order.client_order_id.clone(),
            });
        }
    }

    fn cancel_other_orders_after_ack(
        &self,
        ctx: &ActorContext,
        event: &ActorOrderEvent,
    ) -> Vec<OrderIntent> {
        ctx.resting_orders
            .iter()
            .filter(|order| {
                order.side == event.side
                    && order.client_order_id != event.client_order_id
                    && cancelable_resting_status(order.status, ctx.can_cancel_pending_submit)
            })
            .map(|order| OrderIntent::CancelOrder {
                actor_id: self.params.id.clone(),
                instrument: self.params.instrument.clone(),
                client_order_id: order.client_order_id.clone(),
            })
            .collect()
    }

    fn submit_limit_side(
        &self,
        ctx: &ActorContext,
        side: Side,
        price: f64,
        quantity: f64,
        intents: &mut Vec<OrderIntent>,
    ) {
        if self.post_only && post_only_price_crosses_book(ctx, side, price) {
            return;
        }
        intents.push(OrderIntent::SubmitLimit {
            actor_id: self.params.id.clone(),
            instrument: self.params.instrument.clone(),
            side,
            price,
            quantity,
            post_only: self.post_only,
        });
    }
}

fn post_only_price_crosses_book(ctx: &ActorContext, side: Side, price: f64) -> bool {
    match side {
        Side::Buy => ctx
            .book
            .best_ask()
            .map(|level| price >= level.price)
            .unwrap_or(false),
        Side::Sell => ctx
            .book
            .best_bid()
            .map(|level| price <= level.price)
            .unwrap_or(false),
    }
}

fn preferred_resting_order(resting_orders: &[RestingOrder], side: Side) -> Option<&RestingOrder> {
    resting_orders
        .iter()
        .filter(|order| order.side == side)
        .min_by_key(|order| resting_order_priority(order.status))
}

fn desired_resting_order(
    ctx: &ActorContext,
    side: Side,
    desired_price: f64,
    desired_quantity: f64,
) -> Option<&RestingOrder> {
    ctx.resting_orders.iter().find(|order| {
        order.side == side
            && same_quote(order, desired_price, desired_quantity)
            && active_replacement_status(order.status)
    })
}

fn same_quote(order: &RestingOrder, desired_price: f64, desired_quantity: f64) -> bool {
    nearly_equal(order.price, desired_price) && nearly_equal(order.quantity, desired_quantity)
}

fn nearly_equal(left: f64, right: f64) -> bool {
    (left - right).abs() <= 1e-9
}

fn has_pending_submit(ctx: &ActorContext, side: Side) -> bool {
    ctx.resting_orders
        .iter()
        .any(|order| order.side == side && order.status == ActorOrderStatus::PendingSubmit)
}

fn active_replacement_status(status: ActorOrderStatus) -> bool {
    matches!(
        status,
        ActorOrderStatus::PendingSubmit
            | ActorOrderStatus::Resting
            | ActorOrderStatus::PartiallyFilled
            | ActorOrderStatus::PendingModify
    )
}

fn replacement_is_live(status: ActorOrderStatus) -> bool {
    matches!(
        status,
        ActorOrderStatus::Resting | ActorOrderStatus::PartiallyFilled
    )
}

fn resting_order_priority(status: ActorOrderStatus) -> u8 {
    match status {
        ActorOrderStatus::PendingSubmit
        | ActorOrderStatus::PendingModify
        | ActorOrderStatus::Resting
        | ActorOrderStatus::PartiallyFilled => 0,
        ActorOrderStatus::PendingCancel => 1,
        ActorOrderStatus::Filled
        | ActorOrderStatus::Canceled
        | ActorOrderStatus::Rejected
        | ActorOrderStatus::Expired => 2,
    }
}

fn cancelable_resting_status(status: ActorOrderStatus, can_cancel_pending_submit: bool) -> bool {
    match status {
        ActorOrderStatus::PendingSubmit => can_cancel_pending_submit,
        ActorOrderStatus::Resting
        | ActorOrderStatus::PartiallyFilled
        | ActorOrderStatus::PendingModify => true,
        ActorOrderStatus::PendingCancel
        | ActorOrderStatus::Filled
        | ActorOrderStatus::Canceled
        | ActorOrderStatus::Rejected
        | ActorOrderStatus::Expired => false,
    }
}

fn improves_quote(side: Side, resting_price: f64, desired_price: f64) -> bool {
    match side {
        Side::Buy => desired_price > resting_price,
        Side::Sell => desired_price < resting_price,
    }
}
