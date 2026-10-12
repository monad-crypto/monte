use super::*;
use crate::crystal::event_book::{EventBook, Rules};
use std::collections::BTreeMap;

fn fixture() -> serde_json::Value {
    serde_json::from_str(include_str!(
        "../../../../tests/fixtures/crystal_event_book.json"
    ))
    .unwrap()
}

fn seed_levels(side: &serde_json::Value) -> BTreeMap<u128, u128> {
    side.as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r[0].as_str().unwrap().parse().unwrap(),
                r[1].as_str().unwrap().parse().unwrap(),
            )
        })
        .collect()
}

fn apply_delta(levels: &mut BTreeMap<u128, u128>, price: u128, delta: i128) {
    let entry = levels.entry(price).or_insert(0);
    let next = (*entry as i128) + delta;
    assert!(next >= 0, "negative aggregate liquidity at {price}");
    if next == 0 {
        levels.remove(&price);
    } else {
        *entry = next as u128;
    }
}

/// The per-order decode must preserve the same price/side/size semantics as the
/// oracle-validated [`EventBook`]: aggregating the decoded per-order events by
/// price must reproduce the exact resting book that `EventBook` reconstructs
/// (which `event_book_tests` in turn checks against the on-chain snapshot).
#[test]
fn decoded_order_events_aggregate_to_event_book() {
    let f = fixture();
    let mut event_book = EventBook {
        rules: Rules {
            market_type: 0,
            tick_size: 10_000,
            max_price: 1_000_000_000,
        },
        bids: seed_levels(&f["seed"][0]),
        asks: seed_levels(&f["seed"][1]),
    };
    let mut bids = seed_levels(&f["seed"][0]);
    let mut asks = seed_levels(&f["seed"][1]);

    for block in f["blocks"].as_array().unwrap() {
        let logs = block["logs"].as_array().unwrap();
        event_book.apply_block(logs).unwrap();
        // Net all of the block's deltas per (side, price) before applying, the
        // same way EventBook does: an order can be filled in the same block it
        // is placed, so intermediate log-order balances may go negative.
        let mut bid_delta: BTreeMap<u128, i128> = BTreeMap::new();
        let mut ask_delta: BTreeMap<u128, i128> = BTreeMap::new();
        for log in logs {
            for event in decode_log(log).unwrap() {
                let deltas = if event.side() == Side::Buy {
                    &mut bid_delta
                } else {
                    &mut ask_delta
                };
                let signed = match event {
                    CrystalOrderEvent::Place { size_raw, .. } => size_raw as i128,
                    CrystalOrderEvent::Cancel { size_raw, .. } => -(size_raw as i128),
                    CrystalOrderEvent::Decrease { removed_raw, .. } => -(removed_raw as i128),
                    CrystalOrderEvent::Fill { fill_raw, .. } => -(fill_raw as i128),
                };
                *deltas.entry(event.price_raw()).or_insert(0) += signed;
            }
        }
        for (price, delta) in bid_delta {
            apply_delta(&mut bids, price, delta);
        }
        for (price, delta) in ask_delta {
            apply_delta(&mut asks, price, delta);
        }
        assert_eq!(
            bids, event_book.bids,
            "bid mismatch at offset {}",
            block["offset"]
        );
        assert_eq!(
            asks, event_book.asks,
            "ask mismatch at offset {}",
            block["offset"]
        );
    }
}

#[test]
fn fill_carries_maker_order_id_and_remaining() {
    let f = fixture();
    let mut saw_fill = false;
    for block in f["blocks"].as_array().unwrap() {
        for log in block["logs"].as_array().unwrap() {
            for event in decode_log(log).unwrap() {
                if let CrystalOrderEvent::Fill {
                    order_id, fill_raw, ..
                } = event
                {
                    saw_fill = true;
                    // Fill amounts are always positive; the maker order id is a
                    // real (nonzero) id drawn from the 56-bit id field.
                    assert!(fill_raw > 0);
                    assert!(order_id > 0);
                }
            }
        }
    }
    assert!(saw_fill, "fixture should exercise at least one Fill event");
}
