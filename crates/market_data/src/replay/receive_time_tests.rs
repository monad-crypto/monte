use super::*;
use algo_mm_core::Side;
use algo_mm_feed::{BookUpdate, TradeUpdate};

const SECOND: Timestamp = 1_000_000_000;

fn book(block_ns: Timestamp, received_ns: Option<Timestamp>) -> MarketDataUpdate {
    let mut update = MarketDataUpdate::book_update(
        "KURU1.MONUSDC",
        BookUpdate::new(block_ns, Side::Buy, 1.0, 0.0, 2.0),
    );
    update.header.source_received_timestamp_ns = received_ns;
    update
}

fn trade(block_ns: Timestamp, received_ns: Option<Timestamp>) -> MarketDataUpdate {
    let mut update = MarketDataUpdate::trade_update(
        "KURU1.MONUSDC",
        TradeUpdate::new(block_ns, Side::Sell, 1.0, 2.0),
    );
    update.header.source_received_timestamp_ns = received_ns;
    update
}

fn times(packets: &[MarketDataPacket]) -> Vec<Vec<Timestamp>> {
    packets
        .iter()
        .map(|packet| {
            packet
                .updates()
                .iter()
                .map(|update| match &update.payload {
                    algo_mm_engine::MarketDataUpdatePayload::Level(
                        algo_mm_engine::LevelUpdate::BookUpdate(book),
                    ) => {
                        assert_eq!(book.timestamp, update.timestamp());
                        update.timestamp()
                    }
                    algo_mm_engine::MarketDataUpdatePayload::PublicTrade(
                        algo_mm_engine::PublicTradeUpdate::TradeUpdate(trade),
                    ) => {
                        assert_eq!(trade.timestamp, update.timestamp());
                        update.timestamp()
                    }
                    _ => update.timestamp(),
                })
                .collect()
        })
        .collect()
}

/// An archive recorded before receive times existed replays exactly as before.
#[test]
fn an_archive_without_receive_times_is_untouched() {
    let packets = vec![
        MarketDataPacket::new(vec![book(10 * SECOND, None), trade(10 * SECOND, None)]),
        MarketDataPacket::new(vec![book(9 * SECOND, None)]),
    ];
    let mut clock = ReceiveClock::default();

    let restamped = restamp(packets.clone(), &mut clock, 100 * SECOND, true);

    assert_eq!(restamped, packets);
}

/// Two blocks sharing a whole-second block time but received apart become two
/// packets, each on its receive time, payload timestamps included.
#[test]
fn blocks_received_apart_split_onto_their_receive_times() {
    let packets = vec![MarketDataPacket::new(vec![
        book(10 * SECOND, Some(11 * SECOND + 1)),
        trade(10 * SECOND, Some(11 * SECOND + 1)),
        book(10 * SECOND, Some(11 * SECOND + 400)),
    ])];
    let mut clock = ReceiveClock::default();

    let restamped = restamp(packets, &mut clock, 100 * SECOND, true);

    assert_eq!(
        times(&restamped),
        vec![
            vec![11 * SECOND + 1, 11 * SECOND + 1],
            vec![11 * SECOND + 400]
        ]
    );
}

/// A block re-fetched after a restart has no receive time; it is held at the
/// last one rather than stepping the feed back to its block time.
#[test]
fn a_row_without_a_receive_time_never_steps_back() {
    let packets = vec![
        MarketDataPacket::new(vec![book(10 * SECOND, Some(12 * SECOND))]),
        MarketDataPacket::new(vec![book(11 * SECOND, None)]),
        MarketDataPacket::new(vec![book(13 * SECOND, None)]),
    ];
    let mut clock = ReceiveClock::default();

    let restamped = restamp(packets, &mut clock, 100 * SECOND, true);

    assert_eq!(
        times(&restamped),
        vec![vec![12 * SECOND], vec![12 * SECOND], vec![13 * SECOND]]
    );
}

/// A block read for one window but received after it ends comes back with the
/// window its receive time falls in, ahead of that window's own packets.
#[test]
fn a_block_received_past_its_window_is_deferred_to_the_next() {
    let mut clock = ReceiveClock::default();
    let first = restamp(
        vec![
            MarketDataPacket::new(vec![book(58 * SECOND, Some(59 * SECOND))]),
            MarketDataPacket::new(vec![book(59 * SECOND, Some(61 * SECOND))]),
        ],
        &mut clock,
        60 * SECOND,
        true,
    );
    assert_eq!(times(&first), vec![vec![59 * SECOND]]);

    let second = restamp(
        vec![MarketDataPacket::new(vec![book(
            62 * SECOND,
            Some(63 * SECOND),
        )])],
        &mut clock,
        120 * SECOND,
        true,
    );
    assert_eq!(times(&second), vec![vec![61 * SECOND], vec![63 * SECOND]]);
}

/// A deferred block received past the next window too waits for the window
/// it falls in, and so does a later block held behind it.
#[test]
fn a_deferred_block_waits_for_its_own_window() {
    let mut clock = ReceiveClock::default();
    let first = restamp(
        vec![MarketDataPacket::new(vec![book(
            59 * SECOND,
            Some(125 * SECOND),
        )])],
        &mut clock,
        60 * SECOND,
        true,
    );
    assert!(first.is_empty());

    let second = restamp(
        vec![MarketDataPacket::new(vec![book(70 * SECOND, None)])],
        &mut clock,
        120 * SECOND,
        true,
    );
    assert!(second.is_empty());

    let third = restamp(Vec::new(), &mut clock, 180 * SECOND, true);
    assert_eq!(times(&third), vec![vec![125 * SECOND], vec![125 * SECOND]]);
}

/// A one-shot load has no next window: what is received past its end stays
/// in, for the caller to trim as it trims any packet past the end.
#[test]
fn a_one_shot_load_keeps_what_falls_past_its_end() {
    let mut clock = ReceiveClock::default();

    let restamped = restamp(
        vec![MarketDataPacket::new(vec![book(
            59 * SECOND,
            Some(61 * SECOND),
        )])],
        &mut clock,
        60 * SECOND,
        false,
    );

    assert_eq!(times(&restamped), vec![vec![61 * SECOND]]);
}

/// A packet read past the window's end on block time, as a reader's trailing
/// packet is, passes through for the window filter to drop as it always has;
/// deferring it would replay it twice once the next window reads it again.
#[test]
fn a_packet_past_the_end_on_block_time_is_not_deferred() {
    let mut clock = ReceiveClock::default();

    let restamped = restamp(
        vec![MarketDataPacket::new(vec![book(
            60 * SECOND,
            Some(61 * SECOND),
        )])],
        &mut clock,
        60 * SECOND,
        true,
    );

    assert_eq!(times(&restamped), vec![vec![61 * SECOND]]);
    assert!(clock.deferred.is_empty());
}
