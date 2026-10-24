use super::*;
use crate::live_consume::parse_market_data_envelope;
use algo_mm_core::Side;
use algo_mm_engine::{BookSnapshot, MarketDataUpdate, PerplSourceEventType};
use algo_mm_feed::{BookOrder, BookUpdate, Feed, FeedBookLevel, OrderBookUpdate};

#[test]
fn perpl_snapshot_and_priority_survive_live_transport() {
    let mut first = BookOrder::new("7:50", 10.0);
    first.queue_sequence = Some(1);
    let mut second = BookOrder::new("7:2", 20.0);
    second.queue_sequence = Some(2);
    let mut changed = OrderBookUpdate::new(
        BookUpdate::new(2, Side::Buy, 100.0, 30.0, 35.0),
        "7:50",
        15.0,
    );
    changed.queue_sequence = Some(3);
    let updates = live_updates_from_market_data_updates(vec![
        MarketDataUpdate::book_snapshot(BookSnapshot::new(
            2,
            "PERPL.MONAUSDP",
            vec![FeedBookLevel::new(100.0, vec![first, second])],
            Vec::<FeedBookLevel>::new(),
        )),
        MarketDataUpdate::perpl_order_update(
            "PERPL.MONAUSDP",
            PerplSourceEventType::OrderChanged,
            changed,
        ),
    ]);
    let envelope = market_data_envelope(
        LiveEnvelopeMeta::new("perpl", "MONAUSDP", 1, "test", 2, 2),
        updates,
    );
    let parsed = parse_market_data_envelope(envelope.to_string().as_bytes())
        .unwrap()
        .unwrap();
    let mut feed = Feed::new("PERPL.MONAUSDP");
    for update in parsed.packet.unwrap().updates() {
        if let Some(s) = update.as_book_snapshot() {
            feed = Feed::from_levels("PERPL.MONAUSDP", s.bids.clone(), s.asks.clone());
        } else if let Some(u) = update.as_order_book_update() {
            assert_eq!(u.queue_sequence, Some(3));
            feed.apply_order_book_update(u);
        }
    }
    let orders = &feed.buy_book().best().unwrap().orders;
    assert_eq!(
        orders
            .iter()
            .map(|o| o.order_id.as_ref().unwrap().as_str())
            .collect::<Vec<_>>(),
        vec!["7:2", "7:50"]
    );
    assert_eq!(feed.buy_book().quantity_at(100.0), 35.0);
}
