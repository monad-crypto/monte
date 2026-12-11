//! Last source book/trade callback time in the graph's market clock.
use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, required_id,
    required_string_param,
};
use monte_config::SignalConfig;
use monte_core::{InstrumentId, SignalId};
use monte_feed::{FeedBookUpdate, FeedMultiLevelBookUpdate, FeedTradeUpdate};

struct MarketDataTimestampSignal {
    id: SignalId,
    instruments: Vec<InstrumentId>,
    value: SignalValue,
    valid: bool,
}
impl Signal for MarketDataTimestampSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }
    fn dependencies(&self) -> &[SignalId] {
        &[]
    }
    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.instruments
    }
    fn trade_update_subscriptions(&self) -> &[InstrumentId] {
        &self.instruments
    }
    fn on_book_update(&mut self, ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        if event.is_synthetic {
            SignalUpdate::none()
        } else {
            self.stamp(ctx)
        }
    }
    fn on_multi_level_book_update(
        &mut self,
        ctx: &SignalContext,
        _event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.stamp(ctx)
    }
    fn on_trade_update(&mut self, ctx: &SignalContext, _event: &FeedTradeUpdate) -> SignalUpdate {
        self.stamp(ctx)
    }
    fn value(&self) -> SignalValue {
        self.value.clone()
    }
    fn is_valid(&self) -> bool {
        self.valid
    }
}
impl MarketDataTimestampSignal {
    fn stamp(&mut self, ctx: &SignalContext) -> SignalUpdate {
        self.set_value_and_validity(Some(SignalValue::Integer(i128::from(ctx.now_ns()))))
    }
}
impl MutableSignalState for MarketDataTimestampSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }
    fn valid_mut(&mut self) -> &mut bool {
        &mut self.valid
    }
}
pub(crate) fn build_market_data_timestamp_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    Ok(Box::new(MarketDataTimestampSignal {
        id: required_id(config)?,
        instruments: vec![required_string_param(config, "instrument")?.into()],
        value: SignalValue::Integer(0),
        valid: true,
    }))
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{apply_book, signal_config},
    };
    use serde_json::Value;
    #[test]
    fn timestamp_only_advances_on_its_source_feed_without_packet_cleanup() {
        let mut graph = SignalGraph::from_configs(
            &[signal_config(
                "stamp",
                "MarketDataTimestamp",
                vec![("instrument", Value::from("EX.A"))],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let id = SignalId::from("stamp");
        assert_eq!(graph.signal_value(&id), Some(SignalValue::Integer(0)));
        graph.set_now_ns(100);
        apply_book(&mut graph, "EX.A", 10.0, 12.0);
        assert_eq!(graph.signal_value(&id), Some(SignalValue::Integer(100)));
        graph.set_now_ns(200);
        apply_book(&mut graph, "EX.B", 20.0, 22.0);
        graph.on_before_end_of_packet();
        graph.on_after_packet();
        assert_eq!(graph.signal_value(&id), Some(SignalValue::Integer(100)));
        apply_book(&mut graph, "EX.A", 11.0, 13.0);
        assert_eq!(graph.signal_value(&id), Some(SignalValue::Integer(200)));
        let mut feed = monte_feed::Feed::new("EX.A");
        graph.apply_feed_subscriptions(&mut feed);
        graph.set_now_ns(300);
        assert!(
            graph
                .on_book_update(&FeedBookUpdate::synthetic(&feed, 300))
                .is_empty()
        );
        assert_eq!(graph.signal_value(&id), Some(SignalValue::Integer(200)));
        graph.on_trade_update(&FeedTradeUpdate::new(
            &feed,
            monte_feed::TradeUpdate::new(300, monte_core::Side::Buy, 12.0, 1.0),
        ));
        assert_eq!(graph.signal_value(&id), Some(SignalValue::Integer(300)));
    }
}
