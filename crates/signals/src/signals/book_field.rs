//! `BookField` signal.
//!
//! Parameters:
//! - `instrument`: feed instrument to observe.
//! - `side`: `bid` or `ask`.
//! - `field`: `price` or `quantity`.
//! - `level`: zero-based aggregate book level index.
//!
//! Behavior:
//! - Subscribes to book updates for `instrument`.
//! - On each subscribed book update, reads the requested aggregate book level
//!   from the requested side.
//! - Emits either that level's price or aggregate quantity.
//! - Becomes invalid when the requested level is not present.

use algo_mm_config::SignalConfig;
use algo_mm_core::{InstrumentId, SignalId};
use algo_mm_feed::{Feed, FeedBookUpdate, FeedMultiLevelBookUpdate};

use crate::{
    BuildError, MutableSignalState, Signal, SignalContext, SignalUpdate, SignalValue, required_id,
    required_string_param, required_usize_param,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookFieldSide {
    Bid,
    Ask,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookFieldKind {
    Price,
    Quantity,
}

#[derive(Clone, Debug)]
struct BookFieldSignal {
    id: SignalId,
    book_update_subscriptions: Vec<InstrumentId>,
    side: BookFieldSide,
    field: BookFieldKind,
    level: usize,
    value: SignalValue,
    is_valid: bool,
    dependencies: Vec<SignalId>,
}

impl Signal for BookFieldSignal {
    fn id(&self) -> &SignalId {
        &self.id
    }

    fn dependencies(&self) -> &[SignalId] {
        &self.dependencies
    }

    fn book_update_subscriptions(&self) -> &[InstrumentId] {
        &self.book_update_subscriptions
    }

    fn on_book_update(&mut self, _ctx: &SignalContext, event: &FeedBookUpdate) -> SignalUpdate {
        self.update_from_book(&event.feed)
    }

    fn on_multi_level_book_update(
        &mut self,
        _ctx: &SignalContext,
        event: &FeedMultiLevelBookUpdate,
    ) -> SignalUpdate {
        self.update_from_book(&event.feed)
    }

    fn value(&self) -> SignalValue {
        self.value.clone()
    }

    fn is_valid(&self) -> bool {
        self.is_valid
    }
}

impl BookFieldSignal {
    /// Reads the one level asked for. Aggregating the whole side first would
    /// walk and allocate every level of a book to answer for one of them,
    /// which on a deep venue book costs far more than the read itself.
    fn update_from_book(&mut self, feed: &Feed) -> SignalUpdate {
        let levels = match self.side {
            BookFieldSide::Bid => feed.buy_book().levels(),
            BookFieldSide::Ask => feed.sell_book().levels(),
        };
        let next = levels.get(self.level).map(|level| match self.field {
            BookFieldKind::Price => level.price,
            BookFieldKind::Quantity => level.quantity(),
        });
        self.set_number_and_validity(next)
    }
}

impl MutableSignalState for BookFieldSignal {
    fn value_mut(&mut self) -> &mut SignalValue {
        &mut self.value
    }

    fn valid_mut(&mut self) -> &mut bool {
        &mut self.is_valid
    }
}

pub(crate) fn build_book_field_signal(
    config: &SignalConfig,
) -> Result<Box<dyn Signal>, BuildError> {
    let side = match required_string_param(config, "side")?.as_str() {
        "bid" => BookFieldSide::Bid,
        "ask" => BookFieldSide::Ask,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "side".to_owned(),
                message: format!("must be bid or ask, got {other}"),
            });
        }
    };
    let field = match required_string_param(config, "field")?.as_str() {
        "price" => BookFieldKind::Price,
        "quantity" => BookFieldKind::Quantity,
        other => {
            return Err(BuildError::InvalidField {
                signal: config.id.clone(),
                field: "field".to_owned(),
                message: format!("must be price or quantity, got {other}"),
            });
        }
    };

    Ok(Box::new(BookFieldSignal {
        id: required_id(config)?,
        book_update_subscriptions: vec![required_string_param(config, "instrument")?.into()],
        side,
        field,
        level: required_usize_param(config, "level")?,
        value: SignalValue::default(),
        is_valid: false,
        dependencies: Vec::new(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SignalGraph, SignalRegistry,
        test_support::{apply_book_from_levels, assert_notification, signal_config},
    };
    use serde_json::Value;

    #[test]
    fn book_field_reads_requested_book_level() {
        let mut runtime = SignalGraph::from_configs(
            &[
                signal_config(
                    "BookField:bid_price",
                    "BookField",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("side", Value::String("bid".to_owned())),
                        ("field", Value::String("price".to_owned())),
                        ("level", Value::from(1)),
                    ],
                ),
                signal_config(
                    "BookField:ask_quantity",
                    "BookField",
                    vec![
                        ("instrument", Value::String("EX.A".to_owned())),
                        ("side", Value::String("ask".to_owned())),
                        ("field", Value::String("quantity".to_owned())),
                        ("level", Value::from(0)),
                    ],
                ),
            ],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let updates = apply_book_from_levels(
            &mut runtime,
            "EX.A",
            vec![(9.0, 5.0), (8.0, 2.0)],
            vec![(10.0, 7.0), (11.0, 3.0)],
        );

        assert_notification(&updates, "BookField:bid_price", true, true);
        assert_eq!(
            runtime.signal_value(&SignalId::from("BookField:bid_price")),
            Some(SignalValue::Number(8.0))
        );
        assert_eq!(
            runtime.signal_value(&SignalId::from("BookField:ask_quantity")),
            Some(SignalValue::Number(7.0))
        );
    }

    #[test]
    fn book_field_is_invalid_when_level_is_missing() {
        let mut runtime = SignalGraph::from_configs(
            &[signal_config(
                "BookField:missing",
                "BookField",
                vec![
                    ("instrument", Value::String("EX.A".to_owned())),
                    ("side", Value::String("bid".to_owned())),
                    ("field", Value::String("quantity".to_owned())),
                    ("level", Value::from(2)),
                ],
            )],
            &SignalRegistry::with_builtins(),
        )
        .unwrap();

        let updates =
            apply_book_from_levels(&mut runtime, "EX.A", vec![(9.0, 5.0)], vec![(10.0, 7.0)]);

        assert!(updates.is_empty());
        assert!(!runtime.is_valid(&SignalId::from("BookField:missing")));
    }
}
