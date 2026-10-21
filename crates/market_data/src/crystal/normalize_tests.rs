use super::*;
use crate::crystal::event_book::{fill_topic, orders_topic};
use algo_mm_engine::{
    CrystalSourceEventType, MarketDataUpdatePayload, OrderUpdate, SourceEventType, TradeOrderUpdate,
};
use algo_mm_feed::Feed;
use serde_json::json;

fn market() -> CrystalMarket {
    CrystalMarket {
        symbol: "MONUSDC".to_owned(),
        address: "0x39fAE95717cfD4bdA22317F1c124660A166b6BEc".to_owned(),
        base_decimals: 18,
        quote_decimals: 6,
        scale_factor: "1000000000000000000000".to_owned(),
        distance: 100,
        max_levels: 100,
    }
}

fn u256(value: u128) -> Vec<u8> {
    let mut word = vec![0u8; 16];
    word.extend_from_slice(&value.to_be_bytes());
    word
}

fn order_word(flag: u8, price: u128, id: u128, size: u128) -> Vec<u8> {
    let mut word = vec![0u8; 32];
    word[0] = flag << 4;
    word[1..11].copy_from_slice(&price.to_be_bytes()[6..16]);
    word[11..18].copy_from_slice(&id.to_be_bytes()[9..16]);
    word[18..32].copy_from_slice(&size.to_be_bytes()[2..16]);
    word
}

fn orders_updated_log(entries: &[(u8, u128, u128, u128)]) -> serde_json::Value {
    let mut data = u256(32);
    data.extend(u256((entries.len() * 32) as u128));
    for (flag, price, id, size) in entries {
        data.extend(order_word(*flag, *price, *id, *size));
    }
    json!({
        "topics": [orders_topic(), "0xmarket", "0xowner"],
        "data": format!("0x{}", hex::encode(data)),
    })
}

/// `fillAmount` packs what the maker received (high 128 bits) against what it
/// paid out (low 128 bits), in opposite denominations.
fn fill_amount_word(received: u128, fill: u128) -> Vec<u8> {
    let mut word = received.to_be_bytes().to_vec();
    word.extend_from_slice(&fill.to_be_bytes());
    word
}

fn fill_log(
    flag: u8,
    price: u128,
    id: u128,
    remaining: u128,
    received: u128,
    fill: u128,
) -> serde_json::Value {
    let mut data = order_word(flag, price, id, remaining);
    data.extend(fill_amount_word(received, fill));
    json!({
        "topics": [
            fill_topic(),
            "0xmarket",
            "0x00000000000000000000000000000000000000000000000000000000000000ab",
        ],
        "data": format!("0x{}", hex::encode(data)),
    })
}

fn ctx(log_index: u64) -> CrystalBlockContext {
    CrystalBlockContext {
        timestamp_ns: 1_000,
        block_number: 7,
        transaction_index: Some(0),
        log_index,
        transaction_hash: Some("0xdeadbeef".to_owned()),
    }
}

fn approx(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() < 1e-6,
        "expected {expected}, got {actual}"
    );
}

#[test]
fn normalizes_place_fill_cancel_into_order_by_order_updates() {
    let mut state = CrystalBookState::new(market());
    // Bid id=1 @ 0.02, base 100 (quote size = 100 * 1e6 * 0.02).
    let place_bid = state
        .apply_log(
            &orders_updated_log(&[(2, 20_000_000, 1, 2_000_000)]),
            &ctx(0),
        )
        .unwrap();
    // Ask id=2 @ 0.021, base 50 (base size = 50 * 1e18).
    let place_ask = state
        .apply_log(
            &orders_updated_log(&[(3, 21_000_000, 2, 50_000_000_000_000_000_000)]),
            &ctx(1),
        )
        .unwrap();
    // Taker sell hits the bid for base 30, leaving base 70.
    let fill = state
        .apply_log(
            &fill_log(
                1,
                20_000_000,
                1,
                1_400_000,
                30_030_000_000_000_000_000,
                600_000,
            ),
            &ctx(2),
        )
        .unwrap();
    // Cancel the ask.
    let cancel = state
        .apply_log(&orders_updated_log(&[(1, 21_000_000, 2, 0)]), &ctx(3))
        .unwrap();

    assert_eq!(place_bid.len(), 1);
    assert!(matches!(
        place_bid[0].header.source_event_type,
        SourceEventType::Crystal(CrystalSourceEventType::OrderPlaced)
    ));
    let obu = place_bid[0].as_order_book_update().unwrap();
    assert_eq!(obu.book_update.side, Side::Buy);
    approx(obu.book_update.price, 0.02);
    approx(obu.book_update.qty_before, 0.0);
    approx(obu.book_update.qty_after, 100.0);
    approx(obu.order_qty_after, 100.0);
    assert_eq!(obu.order_id.as_str(), "20000000:1");

    assert!(matches!(
        place_ask[0].payload,
        MarketDataUpdatePayload::Order(OrderUpdate::Add(_))
    ));

    assert_eq!(fill.len(), 1);
    let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(f)) = &fill[0].payload else {
        panic!("expected crystal trade order");
    };
    assert_eq!(f.maker_side, Side::Buy);
    assert_eq!(f.taker_side, Side::Sell);
    approx(f.filled_size, 30.0);
    approx(f.remaining_size, 70.0);
    approx(f.trade_update.size, 30.0);
    assert_eq!(f.trade_update.side, Side::Sell);
    approx(f.order_book_update.order_qty_after, 70.0);
    approx(f.order_book_update.book_update.qty_before, 100.0);
    approx(f.order_book_update.book_update.qty_after, 70.0);
    approx(f.notional, 0.02 * 30.0);
    assert_eq!(f.maker, "0x00000000000000000000000000000000000000ab");
    // The maker paid 0.6 quote and got base worth 0.6006 back: a rebate.
    assert_eq!(f.received_size_raw, Some(30_030_000_000_000_000_000));
    approx(f.fee_quote.unwrap(), -0.0006);

    assert!(matches!(
        cancel[0].header.source_event_type,
        SourceEventType::Crystal(CrystalSourceEventType::OrderCanceled)
    ));
    approx(
        cancel[0].as_order_book_update().unwrap().order_qty_after,
        0.0,
    );

    // Apply the whole sequence to a Feed and confirm the resulting book.
    let mut feed = Feed::new("CRYSTAL.MONUSDC");
    for updates in [place_bid, place_ask, fill, cancel] {
        for update in updates {
            if let Some(obu) = update.as_order_book_update() {
                feed.apply_order_book_update(obu);
            }
        }
    }
    approx(feed.buy_book().quantity_at(0.02), 70.0);
    approx(feed.sell_book().quantity_at(0.021), 0.0);
}

#[test]
fn fill_for_untracked_order_still_prints_trade() {
    let mut state = CrystalBookState::new(market());
    let updates = state
        .apply_log(
            &fill_log(1, 20_000_000, 999, 0, 30_030_000_000_000_000_000, 600_000),
            &ctx(0),
        )
        .unwrap();
    assert_eq!(updates.len(), 1);
    // Untracked maker order: emit a plain public trade, no book mutation.
    assert!(matches!(
        updates[0].payload,
        MarketDataUpdatePayload::PublicTrade(_)
    ));
    approx(updates[0].as_trade_update().unwrap().size, 30.0);
}

/// The maker fee is the gap between what the maker paid out and what it took
/// in, valued at the fill price, and it is the only thing the high half of
/// `fillAmount` is good for. Crystal pays a rebate, so the fee is negative.
#[test]
fn maker_fee_comes_from_what_the_maker_received() {
    let mut state = CrystalBookState::new(market());
    // Bid id=1 @ 0.02 for base 100, ask id=2 @ 0.02 for base 100.
    state
        .apply_log(
            &orders_updated_log(&[(2, 20_000_000, 1, 2_000_000)]),
            &ctx(0),
        )
        .unwrap();
    state
        .apply_log(
            &orders_updated_log(&[(3, 20_000_000, 2, 100_000_000_000_000_000_000)]),
            &ctx(1),
        )
        .unwrap();

    // Taker sell: the maker bid pays 0.6 quote and receives base 30.03.
    let bid_fill = state
        .apply_log(
            &fill_log(
                1,
                20_000_000,
                1,
                1_400_000,
                30_030_000_000_000_000_000,
                600_000,
            ),
            &ctx(2),
        )
        .unwrap();
    // Taker buy: the maker ask pays base 30 and receives 0.6006 quote.
    let ask_fill = state
        .apply_log(
            &fill_log(
                0,
                20_000_000,
                2,
                70_000_000_000_000_000_000,
                600_600,
                30_000_000_000_000_000_000,
            ),
            &ctx(3),
        )
        .unwrap();

    for (updates, side) in [(bid_fill, Side::Buy), (ask_fill, Side::Sell)] {
        let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(f)) = &updates[0].payload
        else {
            panic!("expected crystal trade order");
        };
        assert_eq!(f.maker_side, side);
        approx(f.filled_size, 30.0);
        // Both sides are the same trade seen from opposite books: 10 bp back
        // on a 0.6 quote notional.
        approx(f.fee_quote.unwrap(), -0.0006);
    }
}

/// Rows recorded before `receivedRaw` existed carry no fee at all. Reporting
/// zero would quietly book a rebate venue as fee-free.
#[test]
fn a_fill_without_a_received_amount_has_no_fee() {
    let mut state = CrystalBookState::new(market());
    state
        .apply_log(
            &orders_updated_log(&[(2, 20_000_000, 1, 2_000_000)]),
            &ctx(0),
        )
        .unwrap();
    let updates = state.apply_decoded(
        CrystalOrderEvent::Fill {
            maker_side: Side::Buy,
            price_raw: 20_000_000,
            order_id: 1,
            fill_raw: 600_000,
            remaining_raw: 1_400_000,
            received_raw: None,
        },
        &ctx(1),
        "0xowner",
    );
    let MarketDataUpdatePayload::TradeOrder(TradeOrderUpdate::Crystal(f)) = &updates[0].payload
    else {
        panic!("expected crystal trade order");
    };
    approx(f.filled_size, 30.0);
    assert_eq!(f.received_size_raw, None);
    assert_eq!(f.fee_quote, None);
}

/// A bid left resting after its cancel was missed is proved stale by a new
/// ask below it. The book drops it, publishing nothing for the removal, so the
/// snapshot does not restore what every consumer's feed removed.
#[test]
fn a_resting_order_drops_the_stale_orders_it_crosses_from_the_snapshot() {
    let mut state = CrystalBookState::new(market());
    state
        .apply_log(
            &orders_updated_log(&[(2, 22_000_000, 1, 2_200_000), (2, 19_000_000, 2, 1_900_000)]),
            &ctx(0),
        )
        .unwrap();

    let placed = state
        .apply_log(
            &orders_updated_log(&[(3, 21_000_000, 3, 50_000_000_000_000_000_000)]),
            &ctx(1),
        )
        .unwrap();

    assert_eq!(placed.len(), 1, "only the new ask is published");
    let resting: Vec<(Side, u128)> = state
        .orders()
        .iter()
        .map(|order| (order.side, order.price_raw))
        .collect();
    assert_eq!(resting, [(Side::Buy, 19_000_000), (Side::Sell, 21_000_000)]);
}
