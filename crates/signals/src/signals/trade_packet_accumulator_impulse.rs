//! `TradePacketAccumulatorImpulse` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `attr`: one of `count`, `quantity`, `signed_quantity`, or
//!   `average_price`.
//!
//! Behavior:
//! - Subscribes to trade updates for `instrument`.
//! - Accumulates values within one market data packet.
//! - `count` emits the number of trades seen in the packet.
//! - `quantity` emits the sum of trade sizes.
//! - `signed_quantity` emits the sum of trade size multiplied by side sign.
//! - `average_price` emits the size-weighted average trade price in the packet.
//! - Starts valid at `0.0`.
//! - After the packet, resets its accumulator and value to `0.0`.

use algo_mm_config::SignalConfig;
use algo_mm_core::{InstrumentId, Side, SignalId};
use algo_mm_feed::FeedTradeUpdate;

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, required_id,
    required_string_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TradePacketAccumulatorAttr {
    Count,
    Quantity,
    SignedQuantity,
    AveragePrice,
}

#[derive(Clone, Debug)]
struct TradePacketAccumulatorImpulseSignal {
    id: SignalId,
    trade_update_subscriptions: Vec<InstrumentId>,
    attr: TradePacketAccumulatorAttr,
    trade_count: u64,
    signed_quantity: f64,
    total_quantity: f64,
    total_notional: f64,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

impl Signal for TradePacketAccumulatorImpulseSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn trade_update_subscriptions(&self) -> &[InstrumentId] {
        &self.trade_update_subscriptions
    }

    fn after_packet_subscribed(&self) -> bool {
        true
    }

    fn on_trade_update(&mut self, _ctx: &SignalContext, event: &FeedTradeUpdate) -> SignalUpdate {
        self.trade_count += 1;
        self.signed_quantity += side_sign(event.update.side) * event.update.size;
        self.total_quantity += event.update.size;
        self.total_notional += event.update.price * event.update.size;

        let next = match self.attr {
            TradePacketAccumulatorAttr::Count => self.trade_count as f64,
            TradePacketAccumulatorAttr::Quantity => self.total_quantity,
            TradePacketAccumulatorAttr::SignedQuantity => self.signed_quantity,
            TradePacketAccumulatorAttr::AveragePrice => {
                if self.total_quantity == 0.0 {
                    event.update.price
                } else {
                    self.total_notional / self.total_quantity
                }
            }
        };
        self.set_number_and_validity(Some(next))
    }

    fn on_after_packet(&mut self, _ctx: &SignalContext) -> SignalUpdate {
        self.trade_count = 0;
        self.signed_quantity = 0.0;
        self.total_quantity = 0.0;
        self.total_notional = 0.0;
        self.set_number_and_validity(Some(0.0))
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl MutableSignalState for TradePacketAccumulatorImpulseSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_trade_packet_accumulator_impulse_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let attr = match required_string_param(config, "attr")?.as_str() {
        "count" => TradePacketAccumulatorAttr::Count,
        "quantity" => TradePacketAccumulatorAttr::Quantity,
        "signed_quantity" => TradePacketAccumulatorAttr::SignedQuantity,
        "average_price" => TradePacketAccumulatorAttr::AveragePrice,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "attr".to_owned(),
                message: format!(
                    "must be count, quantity, signed_quantity, or average_price, got {other}"
                ),
            });
        }
    };

    Ok(Box::new(TradePacketAccumulatorImpulseSignal {
        id: required_id(config)?,
        trade_update_subscriptions: vec![required_string_param(config, "instrument")?.into()],
        attr,
        trade_count: 0,
        signed_quantity: 0.0,
        total_quantity: 0.0,
        total_notional: 0.0,
        value: SignalValue::default(),
        is_valid: true,
        dependencies: Vec::new(),
    }))
}

fn side_sign(side: Side) -> f64 {
    match side {
        Side::Buy => 1.0,
        Side::Sell => -1.0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{assert_notification, assert_signal_number_close, signal_config},
    };
    use algo_mm_core::Side;
    use algo_mm_feed::{Feed, FeedTradeUpdate, TradeUpdate};
    use serde_json::Value;

    #[test]
    fn accumulates_trade_packet_values_until_after_packet_cleanup() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "TradePacketAccumulatorImpulse:count",
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("count".to_owned())),
                    ],
                ),
                signal_config(
                    "TradePacketAccumulatorImpulse:quantity",
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "TradePacketAccumulatorImpulse:signed_quantity",
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("signed_quantity".to_owned())),
                    ],
                ),
                signal_config(
                    "TradePacketAccumulatorImpulse:average_price",
                    "TradePacketAccumulatorImpulse",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("attr", Value::String("average_price".to_owned())),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:count");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:quantity");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:signed_quantity");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:average_price");

        apply_trade(&mut runtime, 1, Side::Buy, 10.0, 2.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:count", 1.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 2.0);
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:signed_quantity",
            2.0,
        );
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:average_price",
            10.0,
        );

        apply_trade(&mut runtime, 1, Side::Sell, 20.0, 3.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:count", 2.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 5.0);
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:signed_quantity",
            -1.0,
        );
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:average_price",
            16.0,
        );

        let updates = runtime.on_after_packet();
        assert_notification(&updates, "TradePacketAccumulatorImpulse:count", true, false);
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:count");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:quantity");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:signed_quantity");
        assert_zero_and_valid(&runtime, "TradePacketAccumulatorImpulse:average_price");

        apply_trade(&mut runtime, 2, Side::Buy, 30.0, 4.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:count", 1.0);
        assert_signal_number_close(&runtime, "TradePacketAccumulatorImpulse:quantity", 4.0);
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:signed_quantity",
            4.0,
        );
        assert_signal_number_close(
            &runtime,
            "TradePacketAccumulatorImpulse:average_price",
            30.0,
        );
    }

    #[test]
    fn rejects_unknown_attr() {
        let err = SignalGraph::from_configs(
            &[signal_config(
                "TradePacketAccumulatorImpulse:bad",
                "TradePacketAccumulatorImpulse",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("attr", Value::String("price".to_owned())),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap_err();

        assert!(
            format!("{err}").contains("must be count, quantity, signed_quantity, or average_price")
        );
    }

    fn assert_zero_and_valid(runtime: &SignalGraph, id: &str) {
        assert!(runtime.is_valid(&SignalId::from(id)));
        assert_signal_number_close(runtime, id, 0.0);
    }

    fn apply_trade(
        runtime: &mut SignalGraph,
        timestamp_ns: u64,
        side: Side,
        price: f64,
        size: f64,
    ) {
        let mut feed = Feed::new("EX.A");
        runtime.apply_feed_subscriptions(&mut feed);
        runtime.on_trade_update(&FeedTradeUpdate::new(
            feed,
            TradeUpdate::new(timestamp_ns, side, price, size),
        ));
    }
}
