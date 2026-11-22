use algo_mm_actors::OrderIntent;
use algo_mm_core::{ActorId, InstrumentId, OrderType, Side, TimeInForce, Timestamp};
use algo_mm_execution::LiveOrder;
use std::collections::{BTreeMap, VecDeque};

const NANOS_PER_SECOND: Timestamp = 1_000_000_000;
const QUANTITY_SCALE: f64 = 1_000_000_000.0;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmitRejectPolicyConfig {
    pub same_intent_cooldown_ns: Timestamp,
    pub side_reject_threshold: usize,
    pub side_reject_window_ns: Timestamp,
    pub side_cooldown_ns: Timestamp,
    pub actor_reject_threshold: usize,
    pub actor_reject_window_ns: Timestamp,
    pub stop_strategy_on_actor_threshold: bool,
}

impl SubmitRejectPolicyConfig {
    pub fn minimal_live() -> Self {
        Self {
            same_intent_cooldown_ns: 5 * NANOS_PER_SECOND,
            side_reject_threshold: 3,
            side_reject_window_ns: 10 * NANOS_PER_SECOND,
            side_cooldown_ns: 30 * NANOS_PER_SECOND,
            actor_reject_threshold: 6,
            actor_reject_window_ns: 10 * NANOS_PER_SECOND,
            stop_strategy_on_actor_threshold: true,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct SubmitRejectPolicyAction {
    pub stop_strategy: bool,
    /// The actor's rejects on the instrument within the window, this one
    /// included.
    pub actor_rejects: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct SubmitRejectPolicy {
    config: SubmitRejectPolicyConfig,
    default_tick_size: f64,
    tick_sizes: BTreeMap<InstrumentId, f64>,
    same_intent_blocked_until: BTreeMap<SubmitFingerprint, Timestamp>,
    side_rejects: BTreeMap<SubmitSideKey, VecDeque<Timestamp>>,
    side_blocked_until: BTreeMap<SubmitSideKey, Timestamp>,
    actor_rejects: BTreeMap<SubmitActorInstrumentKey, VecDeque<Timestamp>>,
}

impl SubmitRejectPolicy {
    pub fn new(
        config: SubmitRejectPolicyConfig,
        default_tick_size: f64,
        tick_sizes: BTreeMap<InstrumentId, f64>,
    ) -> Self {
        Self {
            config,
            default_tick_size,
            tick_sizes,
            same_intent_blocked_until: BTreeMap::new(),
            side_rejects: BTreeMap::new(),
            side_blocked_until: BTreeMap::new(),
            actor_rejects: BTreeMap::new(),
        }
    }

    pub fn allows_intent(&mut self, intent: &OrderIntent, timestamp: Timestamp) -> bool {
        if let OrderIntent::ModifyLimit {
            actor_id,
            instrument,
            side,
            price,
            quantity,
        } = intent
        {
            // A modify submits a GTC limit with the old order's post-only
            // flag, which the intent does not carry, so a matching reject with
            // either flag blocks it.
            return [false, true].into_iter().all(|post_only| {
                let fingerprint = self.fingerprint(
                    actor_id,
                    instrument,
                    *side,
                    OrderType::Limit,
                    TimeInForce::Gtc,
                    post_only,
                    *price,
                    *quantity,
                );
                self.allows_fingerprint(&fingerprint, timestamp)
            });
        }
        let Some(fingerprint) = self.fingerprint_for_intent(intent) else {
            return true;
        };
        self.allows_fingerprint(&fingerprint, timestamp)
    }

    fn allows_fingerprint(
        &mut self,
        fingerprint: &SubmitFingerprint,
        timestamp: Timestamp,
    ) -> bool {
        if blocked_until(&mut self.same_intent_blocked_until, fingerprint, timestamp) {
            return false;
        }
        let side_key = SubmitSideKey::from(fingerprint);
        !blocked_until(&mut self.side_blocked_until, &side_key, timestamp)
    }

    pub fn config(&self) -> &SubmitRejectPolicyConfig {
        &self.config
    }

    pub fn record_rejected_order(
        &mut self,
        order: &LiveOrder,
        timestamp: Timestamp,
    ) -> SubmitRejectPolicyAction {
        let fingerprint = self.fingerprint_for_order(order);
        let side_key = SubmitSideKey::from(&fingerprint);
        let actor_key = SubmitActorInstrumentKey::from(&fingerprint);
        self.same_intent_blocked_until.insert(
            fingerprint,
            timestamp.saturating_add(self.config.same_intent_cooldown_ns),
        );

        let side_rejects = self.side_rejects.entry(side_key.clone()).or_default();
        push_recent(side_rejects, timestamp, self.config.side_reject_window_ns);
        if side_rejects.len() >= self.config.side_reject_threshold {
            self.side_blocked_until.insert(
                side_key,
                timestamp.saturating_add(self.config.side_cooldown_ns),
            );
        }

        let actor_rejects = self.actor_rejects.entry(actor_key).or_default();
        push_recent(actor_rejects, timestamp, self.config.actor_reject_window_ns);
        SubmitRejectPolicyAction {
            stop_strategy: self.config.stop_strategy_on_actor_threshold
                && actor_rejects.len() >= self.config.actor_reject_threshold,
            actor_rejects: actor_rejects.len(),
        }
    }

    fn fingerprint_for_intent(&self, intent: &OrderIntent) -> Option<SubmitFingerprint> {
        match intent {
            OrderIntent::SubmitLimit {
                actor_id,
                instrument,
                side,
                price,
                quantity,
                post_only,
            } => Some(self.fingerprint(
                actor_id,
                instrument,
                *side,
                OrderType::Limit,
                TimeInForce::Gtc,
                *post_only,
                *price,
                *quantity,
            )),
            OrderIntent::SubmitIoc {
                actor_id,
                instrument,
                side,
                limit_price,
                quantity,
            } => Some(self.fingerprint(
                actor_id,
                instrument,
                *side,
                OrderType::Ioc,
                TimeInForce::Ioc,
                false,
                *limit_price,
                *quantity,
            )),
            OrderIntent::ModifyLimit { .. }
            | OrderIntent::Cancel { .. }
            | OrderIntent::CancelOrder { .. }
            | OrderIntent::CancelAllForActor { .. } => None,
        }
    }

    fn fingerprint_for_order(&self, order: &LiveOrder) -> SubmitFingerprint {
        self.fingerprint(
            &order.actor_id,
            &order.instrument,
            order.side,
            order.order_type,
            order.time_in_force,
            order.post_only,
            order.price,
            order.quantity,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn fingerprint(
        &self,
        actor_id: &ActorId,
        instrument: &InstrumentId,
        side: Side,
        order_type: OrderType,
        time_in_force: TimeInForce,
        post_only: bool,
        price: f64,
        quantity: f64,
    ) -> SubmitFingerprint {
        let tick_size = self.tick_size_for(instrument);
        SubmitFingerprint {
            actor_id: actor_id.clone(),
            instrument: instrument.clone(),
            side: side_key(side),
            order_type: order_type_key(order_type),
            time_in_force: time_in_force_key(time_in_force),
            post_only,
            price_tick: scaled_by_tick(price, tick_size),
            quantity_tick: scaled_quantity(quantity),
        }
    }

    fn tick_size_for(&self, instrument: &InstrumentId) -> f64 {
        self.tick_sizes
            .get(instrument)
            .copied()
            .unwrap_or(self.default_tick_size)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SubmitFingerprint {
    actor_id: ActorId,
    instrument: InstrumentId,
    side: u8,
    order_type: u8,
    time_in_force: u8,
    post_only: bool,
    price_tick: i64,
    quantity_tick: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SubmitSideKey {
    actor_id: ActorId,
    instrument: InstrumentId,
    side: u8,
}

impl From<&SubmitFingerprint> for SubmitSideKey {
    fn from(fingerprint: &SubmitFingerprint) -> Self {
        Self {
            actor_id: fingerprint.actor_id.clone(),
            instrument: fingerprint.instrument.clone(),
            side: fingerprint.side,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct SubmitActorInstrumentKey {
    actor_id: ActorId,
    instrument: InstrumentId,
}

impl From<&SubmitFingerprint> for SubmitActorInstrumentKey {
    fn from(fingerprint: &SubmitFingerprint) -> Self {
        Self {
            actor_id: fingerprint.actor_id.clone(),
            instrument: fingerprint.instrument.clone(),
        }
    }
}

fn blocked_until<K: Ord + Clone>(
    blocked_until: &mut BTreeMap<K, Timestamp>,
    key: &K,
    timestamp: Timestamp,
) -> bool {
    let Some(until) = blocked_until.get(key).copied() else {
        return false;
    };
    if timestamp < until {
        return true;
    }
    blocked_until.remove(key);
    false
}

fn push_recent(rejects: &mut VecDeque<Timestamp>, timestamp: Timestamp, window_ns: Timestamp) {
    let cutoff = timestamp.saturating_sub(window_ns);
    while rejects.front().is_some_and(|value| *value < cutoff) {
        rejects.pop_front();
    }
    rejects.push_back(timestamp);
}

fn scaled_by_tick(value: f64, tick_size: f64) -> i64 {
    scaled_i64(value / tick_size)
}

fn scaled_quantity(quantity: f64) -> i64 {
    scaled_i64(quantity * QUANTITY_SCALE)
}

fn scaled_i64(value: f64) -> i64 {
    let scaled = value.round();
    if scaled < i64::MIN as f64 {
        i64::MIN
    } else if scaled > i64::MAX as f64 {
        i64::MAX
    } else {
        scaled as i64
    }
}

fn side_key(side: Side) -> u8 {
    match side {
        Side::Buy => 0,
        Side::Sell => 1,
    }
}

fn order_type_key(order_type: OrderType) -> u8 {
    match order_type {
        OrderType::Limit => 0,
        OrderType::Ioc => 1,
    }
}

fn time_in_force_key(time_in_force: TimeInForce) -> u8 {
    match time_in_force {
        TimeInForce::Gtc => 0,
        TimeInForce::Ioc => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_execution::{OrderEvent, OrderManager, RejectReason};

    #[test]
    fn same_intent_reject_suppresses_matching_submit_only() {
        let mut policy = policy();
        let order = live_order(Side::Buy, 100.0, 1.0);
        policy.record_rejected_order(&order, 10);

        assert!(!policy.allows_intent(&submit(Side::Buy, 100.0, 1.0), 11));
        assert!(policy.allows_intent(&submit(Side::Buy, 100.01, 1.0), 11));
        assert!(policy.allows_intent(&submit(Side::Buy, 100.0, 1.0), 5 * NANOS_PER_SECOND + 10));
    }

    /// A rejected modify is a rejected submit of its new order, so the same
    /// modify, or a submit of that order, waits out the same cooldowns.
    #[test]
    fn a_reject_blocks_the_matching_modify_too() {
        let mut policy = policy();
        policy.record_rejected_order(&live_order(Side::Buy, 100.0, 1.0), 10);

        assert!(!policy.allows_intent(&modify(Side::Buy, 100.0, 1.0), 11));
        assert!(policy.allows_intent(&modify(Side::Buy, 100.01, 1.0), 11));

        for (idx, price) in [100.01, 100.02].into_iter().enumerate() {
            policy.record_rejected_order(&live_order(Side::Buy, price, 1.0), 12 + idx as Timestamp);
        }
        assert!(!policy.allows_intent(&modify(Side::Buy, 100.03, 1.0), 14));
        assert!(policy.allows_intent(&modify(Side::Sell, 100.03, 1.0), 14));
    }

    #[test]
    fn repeated_same_side_rejects_trip_side_cooldown() {
        let mut policy = policy();
        for (idx, price) in [100.0, 100.01, 100.02].into_iter().enumerate() {
            policy.record_rejected_order(&live_order(Side::Buy, price, 1.0), idx as Timestamp);
        }

        assert!(!policy.allows_intent(&submit(Side::Buy, 100.03, 1.0), 3));
        assert!(policy.allows_intent(&submit(Side::Sell, 100.03, 1.0), 3));
        assert!(!policy.allows_intent(&submit(Side::Buy, 100.03, 1.0), 30 * NANOS_PER_SECOND + 1));
        assert!(policy.allows_intent(&submit(Side::Buy, 100.03, 1.0), 30 * NANOS_PER_SECOND + 2));
    }

    #[test]
    fn same_side_rejects_spread_past_the_window_do_not_trip_side_cooldown() {
        let mut policy = policy();
        for (idx, price) in [100.0, 100.01, 100.02].into_iter().enumerate() {
            let timestamp = idx as Timestamp * 6 * NANOS_PER_SECOND + 1;
            policy.record_rejected_order(&live_order(Side::Buy, price, 1.0), timestamp);
        }

        assert!(policy.allows_intent(&submit(Side::Buy, 100.03, 1.0), 12 * NANOS_PER_SECOND + 2));
    }

    #[test]
    fn repeated_actor_rejects_request_strategy_stop() {
        let mut policy = policy();
        let mut action = SubmitRejectPolicyAction::default();
        for idx in 0..6 {
            action =
                policy.record_rejected_order(&live_order(Side::Buy, 100.0 + idx as f64, 1.0), idx);
        }

        assert!(action.stop_strategy);
    }

    #[test]
    fn actor_rejects_spread_past_the_window_do_not_stop_strategy() {
        let mut policy = policy();
        let mut action = SubmitRejectPolicyAction::default();
        for idx in 0..6 {
            let side = if idx % 2 == 0 { Side::Buy } else { Side::Sell };
            action = policy.record_rejected_order(
                &live_order(side, 100.0 + idx as f64, 1.0),
                idx * 3 * NANOS_PER_SECOND + 1,
            );
        }

        assert!(!action.stop_strategy);
    }

    fn policy() -> SubmitRejectPolicy {
        SubmitRejectPolicy::new(
            SubmitRejectPolicyConfig::minimal_live(),
            0.01,
            BTreeMap::new(),
        )
    }

    fn submit(side: Side, price: f64, quantity: f64) -> OrderIntent {
        OrderIntent::SubmitLimit {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU1.XAUT0USDC"),
            side,
            price,
            quantity,
            post_only: true,
        }
    }

    fn modify(side: Side, price: f64, quantity: f64) -> OrderIntent {
        OrderIntent::ModifyLimit {
            actor_id: ActorId::from("Quoter:q"),
            instrument: InstrumentId::from("KURU1.XAUT0USDC"),
            side,
            price,
            quantity,
        }
    }

    fn live_order(side: Side, price: f64, quantity: f64) -> LiveOrder {
        let mut manager = OrderManager::new("Strategy:s");
        let request = manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q"),
                    instrument: InstrumentId::from("KURU1.XAUT0USDC"),
                    side,
                    price,
                    quantity,
                    post_only: true,
                }],
                0,
            )
            .unwrap()
            .remove(0);
        let internal_order_id = request.internal_order_id().clone();
        manager
            .apply_order_event(OrderEvent::Rejected {
                timestamp: 1,
                internal_order_id: internal_order_id.clone(),
                reason: RejectReason::Reverted("transaction reverted".to_owned()),
                transaction_hash: None,
            })
            .unwrap();
        manager.live_order(&internal_order_id).unwrap().clone()
    }
}
