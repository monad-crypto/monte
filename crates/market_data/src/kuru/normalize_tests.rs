use super::*;

fn order(id: i64, side: Side, price: f64) -> KuruRestingOrder {
    KuruRestingOrder {
        order_id: id,
        side,
        price,
        size: 2.0,
    }
}

fn creation(side: Side, price: f64) -> KuruIncrementalAction {
    KuruIncrementalAction::OrderCreated(KuruOrderCreatedAction {
        source_event_type: KuruSourceEventType::OrderCreated,
        resting_order: order(99, side, price),
        owner: String::new(),
        price_raw: price as i64,
        size_raw: "2".into(),
        flipped_id: 0,
        flipped_price_raw: 0,
        flipped_price: 0.0,
    })
}

fn trade(side: Side, price: f64) -> KuruIncrementalAction {
    KuruIncrementalAction::Trade(KuruTradeAction {
        order_id: 99,
        taker_side: side,
        price,
        maker: String::new(),
        taker: String::new(),
        price_raw: price.to_string(),
        filled_size_raw: "1".into(),
        filled_size: 1.0,
        remaining_size_raw: "0".into(),
        remaining_size: 0.0,
        notional: price,
    })
}

#[test]
fn crossing_evidence_removes_all_strictly_worse_orders_without_publishing_removals() {
    for resting_side in [Side::Buy, Side::Sell] {
        for is_trade in [false, true] {
            let invalid_price = if resting_side == Side::Buy {
                101.0
            } else {
                99.0
            };
            let valid_price = if resting_side == Side::Buy {
                99.0
            } else {
                101.0
            };
            let mut book = KuruBookState::from_orders([
                order(1, resting_side, invalid_price),
                order(2, resting_side, invalid_price),
                order(3, resting_side, 100.0),
                order(4, resting_side, valid_price),
            ]);
            let action = if is_trade {
                trade(opposite_side(resting_side), 100.0)
            } else {
                creation(opposite_side(resting_side), 100.0)
            };
            let updates = book
                .apply_incremental_action(action, 100, None, InstrumentId::from("KURU1.MONUSDC"))
                .unwrap();
            // Only the event itself goes out; a consumer's feed removes the
            // same orders on its own.
            assert_eq!(updates.len(), 1);
            assert!(!book.orders.contains_key(&1));
            assert!(!book.orders.contains_key(&2));
            assert!(book.orders.contains_key(&3));
            assert!(book.orders.contains_key(&4));
            let late_cancel = KuruIncrementalAction::OrderCanceled(KuruOrderCanceledAction {
                order_id: 1,
                owner: String::new(),
                side: resting_side,
                price_raw: invalid_price as i64,
                price: invalid_price,
                size_raw: "2".into(),
                size: 2.0,
            });
            assert!(
                book.apply_incremental_action(
                    late_cancel,
                    101,
                    None,
                    InstrumentId::from("KURU1.MONUSDC")
                )
                .unwrap()
                .is_empty()
            );
        }
    }
}

#[test]
fn creation_keeps_same_side_orders() {
    for side in [Side::Buy, Side::Sell] {
        let mut book = KuruBookState::from_orders([order(1, side, 99.0), order(2, side, 101.0)]);
        book.apply_incremental_action(
            creation(side, 100.0),
            100,
            None,
            InstrumentId::from("KURU1.MONUSDC"),
        )
        .unwrap();
        assert_eq!(book.orders.len(), 3);
    }
}
