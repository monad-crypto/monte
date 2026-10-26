//! The event payload the level-change recorders share: Binance, Bybit, OKX,
//! Lighter and Coinbase.
//!
//! Each records a book snapshot, absolute level changes, and trades, and
//! their schemas share that payload union; only a trade's extra fields
//! differ by venue. Replay reads the same payload back in
//! `replay::level_archive`.

use crate::live_publish::{LiveBookLevel, LiveMarketDataUpdate};
use crate::recorder_common::side_avro_enum;
use algo_mm_core::Side;
use apache_avro::types::Value;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Level {
    pub price: f64,
    pub size: f64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LevelChange {
    pub side: Side,
    pub price: f64,
    pub size: f64,
}

/// The side a venue's trades record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ArchivedTradeSide {
    Aggressor,
    /// Coinbase `market_trades.side`: the resting order's side, which replay
    /// and the live stream invert.
    Maker,
}

impl ArchivedTradeSide {
    pub(crate) fn aggressor_side(self, side: Side) -> Side {
        match self {
            Self::Aggressor => side,
            Self::Maker => match side {
                Side::Buy => Side::Sell,
                Side::Sell => Side::Buy,
            },
        }
    }
}

#[derive(Clone)]
pub(crate) enum LevelPayload<T> {
    Snapshot {
        bids: Vec<Level>,
        asks: Vec<Level>,
    },
    L2Update {
        changes: Vec<LevelChange>,
    },
    Trade {
        side: Side,
        price: f64,
        size: f64,
        trade_id: String,
        /// The venue's own trade fields, written after `tradeId`.
        extra: T,
    },
}

/// Whether a trade printed anything. Binance's USD-M trade stream sends
/// `X: NA` trades with a zero price and size, which recordings from before
/// 2026-10-26 hold; the live stream and replay both drop one, so trade
/// signals never see it.
pub(crate) fn is_print(price: f64, size: f64) -> bool {
    price > 0.0 && size > 0.0
}

/// A venue's trade fields beyond side, price, size and trade id.
pub(crate) trait TradeExtra {
    fn avro_fields(self) -> Vec<(String, Value)>;
}

impl TradeExtra for () {
    fn avro_fields(self) -> Vec<(String, Value)> {
        Vec::new()
    }
}

impl<T: TradeExtra> LevelPayload<T> {
    pub(crate) fn event_type(&self) -> Value {
        match self {
            Self::Snapshot { .. } => Value::Enum(1, "Snapshot".to_string()),
            Self::L2Update { .. } => Value::Enum(2, "L2Update".to_string()),
            Self::Trade { .. } => Value::Enum(3, "Trade".to_string()),
        }
    }

    pub(crate) fn to_avro(self) -> Value {
        match self {
            Self::Snapshot { bids, asks } => Value::Union(
                0,
                Box::new(Value::Record(vec![
                    ("bids".to_string(), Value::Array(level_values(bids))),
                    ("asks".to_string(), Value::Array(level_values(asks))),
                ])),
            ),
            Self::L2Update { changes } => Value::Union(
                1,
                Box::new(Value::Record(vec![(
                    "changes".to_string(),
                    Value::Array(level_change_values(changes)),
                )])),
            ),
            Self::Trade {
                side,
                price,
                size,
                trade_id,
                extra,
            } => {
                let mut fields = vec![
                    ("side".to_string(), side_avro_enum(side)),
                    ("price".to_string(), Value::Double(price)),
                    ("size".to_string(), Value::Double(size)),
                    ("tradeId".to_string(), Value::String(trade_id)),
                ];
                fields.extend(extra.avro_fields());
                Value::Union(2, Box::new(Value::Record(fields)))
            }
        }
    }
}

impl<T> LevelPayload<T> {
    /// The live stream carries the venue's levels as sent, without a before
    /// quantity or level index, and replay builds the same updates
    /// (`LevelEvent::into_updates`).
    pub(crate) fn live_updates(self, trade_side: ArchivedTradeSide) -> Vec<LiveMarketDataUpdate> {
        match self {
            Self::Snapshot { bids, asks } => vec![LiveMarketDataUpdate::BookSnapshot {
                bids: live_levels(bids),
                asks: live_levels(asks),
            }],
            Self::L2Update { changes } => changes
                .into_iter()
                .map(|change| LiveMarketDataUpdate::BookDelta {
                    side: change.side.into(),
                    price: change.price,
                    qty_before: None,
                    qty_after: change.size,
                    level: None,
                })
                .collect(),
            Self::Trade { price, size, .. } if !is_print(price, size) => Vec::new(),
            Self::Trade {
                side,
                price,
                size,
                trade_id,
                ..
            } => vec![LiveMarketDataUpdate::Trade {
                side: trade_side.aggressor_side(side).into(),
                price,
                quantity: size,
                trade_id: Some(trade_id),
            }],
        }
    }
}

fn live_levels(levels: Vec<Level>) -> Vec<LiveBookLevel> {
    levels
        .into_iter()
        .map(|level| LiveBookLevel::new(level.price, level.size))
        .collect()
}

fn level_values(levels: Vec<Level>) -> Vec<Value> {
    levels
        .into_iter()
        .map(|level| {
            Value::Record(vec![
                ("price".to_string(), Value::Double(level.price)),
                ("size".to_string(), Value::Double(level.size)),
            ])
        })
        .collect()
}

fn level_change_values(changes: Vec<LevelChange>) -> Vec<Value> {
    changes
        .into_iter()
        .map(|change| {
            Value::Record(vec![
                ("side".to_string(), side_avro_enum(change.side)),
                ("price".to_string(), Value::Double(change.price)),
                ("size".to_string(), Value::Double(change.size)),
            ])
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::live_publish::LiveSide;

    fn trade(side: Side) -> LevelPayload<()> {
        LevelPayload::Trade {
            side,
            price: 100.0,
            size: 2.0,
            trade_id: "1".to_string(),
            extra: (),
        }
    }

    fn live_trade_side(updates: Vec<LiveMarketDataUpdate>) -> LiveSide {
        match updates.as_slice() {
            [LiveMarketDataUpdate::Trade { side, .. }] => *side,
            other => panic!("expected one trade, got {other:?}"),
        }
    }

    #[test]
    fn live_trade_carries_the_aggressor_side() {
        let aggressor = ArchivedTradeSide::Aggressor;
        assert_eq!(
            live_trade_side(trade(Side::Sell).live_updates(aggressor)),
            LiveSide::Sell
        );
        // A resting sell was lifted: the aggressor bought.
        let maker = ArchivedTradeSide::Maker;
        assert_eq!(
            live_trade_side(trade(Side::Sell).live_updates(maker)),
            LiveSide::Buy
        );
        assert_eq!(
            live_trade_side(trade(Side::Buy).live_updates(maker)),
            LiveSide::Sell
        );
    }

    #[test]
    fn live_trade_with_no_price_or_size_publishes_nothing() {
        let payload = LevelPayload::Trade {
            side: Side::Buy,
            price: 0.0,
            size: 0.0,
            trade_id: "1".to_string(),
            extra: (),
        };
        assert!(
            payload
                .live_updates(ArchivedTradeSide::Aggressor)
                .is_empty()
        );
    }

    #[test]
    fn live_level_changes_carry_the_quantity_after() {
        let updates = LevelPayload::<()>::L2Update {
            changes: vec![LevelChange {
                side: Side::Buy,
                price: 99.0,
                size: 0.0,
            }],
        }
        .live_updates(ArchivedTradeSide::Aggressor);
        assert_eq!(
            updates,
            vec![LiveMarketDataUpdate::BookDelta {
                side: LiveSide::Buy,
                price: 99.0,
                qty_before: None,
                qty_after: 0.0,
                level: None,
            }]
        );
    }
}
