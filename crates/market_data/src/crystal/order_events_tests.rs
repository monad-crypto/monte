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
fn fill_carries_maker_order_id_remaining_and_received() {
    let f = fixture();
    let scale: u128 = f["config"]["markets"][0]["scale_factor"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let mut saw_fill = false;
    for block in f["blocks"].as_array().unwrap() {
        for log in block["logs"].as_array().unwrap() {
            for event in decode_log(log).unwrap() {
                if let CrystalOrderEvent::Fill {
                    maker_side,
                    price_raw,
                    order_id,
                    fill_raw,
                    received_raw,
                    ..
                } = event
                {
                    saw_fill = true;
                    // Fill amounts are always positive; the maker order id is a
                    // real (nonzero) id drawn from the 56-bit id field.
                    assert!(fill_raw > 0);
                    assert!(order_id > 0);
                    // Both sides of the fill, valued in raw quote units, so the
                    // comparison is exact. A maker that received nothing would
                    // read as a fee of the entire notional, which is how an
                    // unpopulated high word in this fixture would show up.
                    let received = received_raw.expect("recorded fills record what was received");
                    let (paid_value, received_value) = match maker_side {
                        Side::Buy => (fill_raw * scale, received * price_raw),
                        Side::Sell => (fill_raw * price_raw, received * scale),
                    };
                    assert!(
                        received_value >= paid_value,
                        "Crystal pays a maker rebate, so {received_value} should not be below \
                         {paid_value}"
                    );
                    assert!(
                        received_value <= paid_value / 100 * 101,
                        "a maker rebate over 1% means the received amount is misread"
                    );
                }
            }
        }
    }
    assert!(saw_fill, "fixture should exercise at least one Fill event");
}

/// Pin the `fillAmount` split against a real recorded MON/USDC fill. The high
/// half is the only record of what the maker got back, and so the only way to
/// recover the fee; reading the wrong 16 bytes would silently invent one.
#[test]
fn fill_decodes_what_the_maker_received_from_a_recorded_log() {
    let recording: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/crystal_monusdc_2026-09-20_061250_062250.json"
    ))
    .unwrap();
    let topic = fill_topic();
    let log = recording["logs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|log| log["topics"][0].as_str() == Some(topic.as_str()))
        .expect("the recorded window contains a Fill log");

    let events = decode_log(log).unwrap();
    let [
        CrystalOrderEvent::Fill {
            maker_side,
            price_raw,
            fill_raw,
            remaining_raw,
            received_raw,
            ..
        },
    ] = events[..]
    else {
        panic!("expected one Fill, got {events:?}");
    };
    // A resting bid fully consumed: it paid 5 USDC (6 decimals) and received
    // 208.34375 MON (18 decimals), which at 0.024 is worth 5.00025 USDC.
    assert_eq!(maker_side, Side::Buy);
    assert_eq!(price_raw, 24_000_000);
    assert_eq!(fill_raw, 5_000_000);
    assert_eq!(remaining_raw, 0);
    assert_eq!(received_raw, Some(208_343_750_520_859_376_301));
}
