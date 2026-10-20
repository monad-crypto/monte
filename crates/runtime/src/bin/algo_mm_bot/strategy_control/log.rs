use super::StrategyTelemetryHandle;
use algo_mm_core::{Side, Timestamp};
use algo_mm_execution::{OrderEvent, OrderManager};
use algo_mm_post_trade::{ActionRecord, ActionType};
use serde::Serialize;
use std::time::Duration;

const FLUSH_TIMEOUT: Duration = Duration::from_millis(500);

/// Order actions, fills, rejections, and runtime errors for the viewer's
/// per-strategy log. Entries are batched per runtime step and published on the
/// strategy's log subject; the batch sequence lets a reader see dropped batches.
pub(crate) struct StrategyLog {
    publisher: Option<StrategyTelemetryHandle>,
    strategy_id: String,
    session_id: String,
    sequence: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StrategyLogKind {
    Submit,
    Cancel,
    Modify,
    Fill,
    Reject,
    CancelReject,
    Error,
    /// The runtime repaired something that should not have happened, such as
    /// a feed removing stale orders a trade crossed, and carried on.
    Warn,
    /// A runtime event worth an operator's eye that is not a failure, such as
    /// a stale feed becoming fresh again.
    Info,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub(crate) struct StrategyLogEntry {
    pub(crate) timestamp_ns: Timestamp,
    pub(crate) kind: StrategyLogKind,
    pub(crate) internal_order_id: Option<String>,
    pub(crate) instrument: Option<String>,
    pub(crate) side: Option<&'static str>,
    pub(crate) price: Option<f64>,
    pub(crate) quantity: Option<f64>,
    pub(crate) message: Option<String>,
    pub(crate) transaction_hash: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct StrategyLogBatch {
    pub(crate) schema_version: u64,
    pub(crate) message_type: &'static str,
    pub(crate) strategy_id: String,
    pub(crate) session_id: String,
    pub(crate) sequence: u64,
    pub(crate) entries: Vec<StrategyLogEntry>,
}

impl StrategyLog {
    /// Logs nowhere until `attach` is called.
    pub(crate) fn disabled() -> Self {
        Self {
            publisher: None,
            strategy_id: String::new(),
            session_id: String::new(),
            sequence: 0,
        }
    }

    pub(crate) fn attach(&mut self, comms: &super::StrategyComms) {
        self.publisher = Some(comms.telemetry.clone());
        self.strategy_id.clone_from(&comms.context.strategy_id);
        self.session_id.clone_from(&comms.context.session_id);
    }

    pub(crate) fn publish(&mut self, entries: Vec<StrategyLogEntry>) {
        if entries.is_empty() {
            return;
        }
        let Some(publisher) = &self.publisher else {
            return;
        };
        self.sequence = self.sequence.saturating_add(1);
        publisher.publish_log(StrategyLogBatch {
            schema_version: 1,
            message_type: "strategy_log",
            strategy_id: self.strategy_id.clone(),
            session_id: self.session_id.clone(),
            sequence: self.sequence,
            entries,
        });
    }

    pub(crate) fn flush(&self) {
        if let Some(publisher) = &self.publisher {
            publisher.flush(FLUSH_TIMEOUT);
        }
    }

    pub(crate) fn error(&mut self, timestamp_ns: Timestamp, message: impl Into<String>) {
        self.message(timestamp_ns, StrategyLogKind::Error, message);
    }

    pub(crate) fn warn(&mut self, timestamp_ns: Timestamp, message: impl Into<String>) {
        self.message(timestamp_ns, StrategyLogKind::Warn, message);
    }

    pub(crate) fn info(&mut self, timestamp_ns: Timestamp, message: impl Into<String>) {
        self.message(timestamp_ns, StrategyLogKind::Info, message);
    }

    fn message(
        &mut self,
        timestamp_ns: Timestamp,
        kind: StrategyLogKind,
        message: impl Into<String>,
    ) {
        self.publish(vec![StrategyLogEntry {
            timestamp_ns,
            kind,
            internal_order_id: None,
            instrument: None,
            side: None,
            price: None,
            quantity: None,
            message: Some(message.into()),
            transaction_hash: None,
        }]);
    }
}

/// A modify is logged as the new order, naming the order it replaces; its
/// outcome arrives as the parent's cancel and the new order's ack or reject.
pub(crate) fn action_entries(records: &[ActionRecord]) -> impl Iterator<Item = StrategyLogEntry> {
    records.iter().map(|record| StrategyLogEntry {
        timestamp_ns: record.timestamp,
        kind: match record.action_type {
            ActionType::Submit | ActionType::IocSubmit => StrategyLogKind::Submit,
            ActionType::Cancel => StrategyLogKind::Cancel,
            ActionType::Modify => StrategyLogKind::Modify,
        },
        internal_order_id: record.internal_order_id.as_ref().map(ToString::to_string),
        instrument: Some(record.instrument.to_string()),
        side: Some(side_text(record.side)),
        price: record.price,
        quantity: record.quantity,
        message: record
            .parent_internal_order_id
            .as_ref()
            .map(|parent| format!("replaces {parent}")),
        transaction_hash: None,
    })
}

/// Fills and rejections, described with the order they belong to. Run after
/// the event is applied so a submit reject still finds its order.
pub(crate) fn order_event_entry(
    event: &OrderEvent,
    orders: &OrderManager,
) -> Option<StrategyLogEntry> {
    let order = orders.live_order(event.internal_order_id());
    let (kind, reason, transaction_hash) = match event {
        OrderEvent::Rejected {
            reason,
            transaction_hash,
            ..
        } => (StrategyLogKind::Reject, reason, transaction_hash),
        OrderEvent::CancelRejected {
            reason,
            transaction_hash,
            ..
        } => (StrategyLogKind::CancelReject, reason, transaction_hash),
        OrderEvent::Filled {
            timestamp,
            internal_order_id,
            side,
            price,
            quantity,
            ..
        } => {
            return Some(StrategyLogEntry {
                timestamp_ns: *timestamp,
                kind: StrategyLogKind::Fill,
                internal_order_id: Some(internal_order_id.to_string()),
                instrument: order.map(|order| order.instrument.to_string()),
                side: Some(side_text(*side)),
                price: Some(*price),
                quantity: Some(*quantity),
                message: None,
                transaction_hash: None,
            });
        }
        _ => return None,
    };
    // A rejected submit never rested, so its size is the order's; a rejected
    // cancel leaves what was still resting.
    let quantity = order.map(|order| match kind {
        StrategyLogKind::Reject => order.quantity,
        _ => order.remaining_quantity,
    });
    Some(StrategyLogEntry {
        timestamp_ns: event.timestamp(),
        kind,
        internal_order_id: Some(event.internal_order_id().to_string()),
        instrument: order.map(|order| order.instrument.to_string()),
        side: order.map(|order| side_text(order.side)),
        price: order.map(|order| order.price),
        quantity,
        message: Some(reason.clone()),
        transaction_hash: transaction_hash.clone(),
    })
}

fn side_text(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use algo_mm_actors::OrderIntent;
    use algo_mm_core::{ActorId, InstrumentId, InternalOrderId};
    use algo_mm_execution::{CancelOrderRequest, OrderRequest};
    use algo_mm_post_trade::{BboRecord, DecisionContextRecord};
    use algo_mm_strategy::StrategyMode;

    /// The viewer keys a line's level and text on `kind`, so the wire names
    /// are a contract: a stale feed is an error, its recovery is info, and a
    /// feed removing stale orders is a warning.
    #[test]
    fn message_kinds_serialize_as_the_viewer_expects() {
        assert_eq!(
            serde_json::to_value(StrategyLogKind::Error).unwrap(),
            serde_json::json!("error")
        );
        assert_eq!(
            serde_json::to_value(StrategyLogKind::Warn).unwrap(),
            serde_json::json!("warn")
        );
        assert_eq!(
            serde_json::to_value(StrategyLogKind::Info).unwrap(),
            serde_json::json!("info")
        );
    }

    const BID: &str = "Strategy:test|Quoter:q1|buy|1";

    fn manager_with_pending_bid() -> OrderManager {
        let mut manager = OrderManager::new("Strategy:test");
        manager
            .apply_intents(
                [OrderIntent::SubmitLimit {
                    actor_id: ActorId::from("Quoter:q1"),
                    instrument: InstrumentId::from("KURU.MONUSDC"),
                    side: Side::Buy,
                    price: 0.0341,
                    quantity: 120.0,
                    post_only: true,
                }],
                100,
            )
            .unwrap();
        manager
    }

    fn context() -> DecisionContextRecord {
        DecisionContextRecord {
            strategy_id: "Strategy:test".into(),
            prod_strategy_id: 1,
            actor_type: "Quoter".to_owned(),
            strategy_mode: StrategyMode::Normal.into(),
            position_instr: 0.0,
            fair_value_signal_id: "fv".into(),
            fair_value: 0.0342,
            fair_value_is_valid: true,
            bbo: BboRecord {
                best_bid_price: None,
                best_bid_quantity: None,
                best_ask_price: None,
                best_ask_quantity: None,
            },
            top_level_signals: Vec::new(),
        }
    }

    #[test]
    fn rejected_submit_is_described_by_its_order() {
        let mut manager = manager_with_pending_bid();
        let rejected = OrderEvent::Rejected {
            timestamp: 200,
            internal_order_id: InternalOrderId::from(BID),
            reason: "transaction reverted: PostOnlyError()".to_owned(),
            transaction_hash: Some("0xabc".to_owned()),
        };
        manager.apply_order_event(rejected.clone()).unwrap();

        assert_eq!(
            order_event_entry(&rejected, &manager),
            Some(StrategyLogEntry {
                timestamp_ns: 200,
                kind: StrategyLogKind::Reject,
                internal_order_id: Some(BID.to_owned()),
                instrument: Some("KURU.MONUSDC".to_owned()),
                side: Some("buy"),
                price: Some(0.0341),
                quantity: Some(120.0),
                message: Some("transaction reverted: PostOnlyError()".to_owned()),
                transaction_hash: Some("0xabc".to_owned()),
            })
        );
    }

    /// The viewer's `strategy_log` parser reads exactly these fields.
    #[test]
    fn batch_wire_format() {
        let batch = StrategyLogBatch {
            schema_version: 1,
            message_type: "strategy_log",
            strategy_id: "Strategy:test".to_owned(),
            session_id: "s1".to_owned(),
            sequence: 7,
            entries: vec![StrategyLogEntry {
                timestamp_ns: 200,
                kind: StrategyLogKind::CancelReject,
                internal_order_id: Some(BID.to_owned()),
                instrument: Some("KURU.MONUSDC".to_owned()),
                side: Some("sell"),
                price: Some(0.0345),
                quantity: Some(12.5),
                message: Some("transaction reverted: OrderAlreadyFilledOrCancelled()".to_owned()),
                transaction_hash: None,
            }],
        };
        assert_eq!(
            serde_json::to_value(&batch).unwrap(),
            serde_json::json!({
                "schema_version": 1,
                "message_type": "strategy_log",
                "strategy_id": "Strategy:test",
                "session_id": "s1",
                "sequence": 7,
                "entries": [{
                    "timestamp_ns": 200,
                    "kind": "cancel_reject",
                    "internal_order_id": BID,
                    "instrument": "KURU.MONUSDC",
                    "side": "sell",
                    "price": 0.0345,
                    "quantity": 12.5,
                    "message": "transaction reverted: OrderAlreadyFilledOrCancelled()",
                    "transaction_hash": null
                }]
            })
        );
    }

    #[test]
    fn accepts_are_not_logged() {
        let manager = manager_with_pending_bid();
        let accepted = OrderEvent::Accepted {
            timestamp: 200,
            internal_order_id: InternalOrderId::from(BID),
            venue_order_id: "7".into(),
            transaction_hash: None,
        };
        assert_eq!(order_event_entry(&accepted, &manager), None);
    }

    #[test]
    fn cancel_actions_carry_the_resting_order() {
        let manager = manager_with_pending_bid();
        let order = manager.live_order(&InternalOrderId::from(BID));
        let cancel = OrderRequest::Cancel(CancelOrderRequest {
            timestamp: 300,
            internal_order_id: InternalOrderId::from(BID),
            venue_order_id: None,
            actor_id: ActorId::from("Quoter:q1"),
            instrument: InstrumentId::from("KURU.MONUSDC"),
            side: Side::Buy,
        });
        let record = ActionRecord::from_order_request_with_live_order(&cancel, context(), order);

        let entries: Vec<_> = action_entries(std::slice::from_ref(&record)).collect();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].kind, StrategyLogKind::Cancel);
        assert_eq!(entries[0].side, Some("buy"));
        assert_eq!(entries[0].price, Some(0.0341));
        assert_eq!(entries[0].quantity, Some(120.0));
    }
}
