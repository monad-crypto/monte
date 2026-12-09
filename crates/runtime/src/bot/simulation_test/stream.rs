//! Per-venue live-stream encoding: turns the simulated market's full public
//! books into the updates each venue's real recorder publishes on NATS.
//!
//! - All-snapshot venues (`Hyperliquid`, `HelloTrade`, `Upbit`) send a venue
//!   `BookSnapshot` on every book event.
//! - Subscribe-snapshot venues (`Coinbase`, `OKX`, `Lighter`) send one venue
//!   `BookSnapshot` on start and on recorder restart, then `BookDelta` level
//!   replacements.
//! - Periodic-snapshot level venues (`Binance`, `Bitget`, `Bybit`, `CDC`,
//!   `Gate`, `Kraken`, `KuCoin`, `UNIV3`, `UNIV4`) send a venue `BookSnapshot`
//!   on start, on recorder restart, and every round UTC minute, with
//!   `BookDelta` level replacements between.
//! - Order-by-order venues (`KURU1`, `KURU2`, `Perpl`, `Crystal`, Databento
//!   MBO) send a recorder `BookSnapshot` carrying each resting order on start,
//!   on recorder restart, and every round UTC minute, with per-order updates
//!   between.

use super::market::Book;
use monte_core::{InstrumentId, OrderId, Side};
use monte_engine::{BookSnapshot, MarketDataUpdate, SourceExchange};
use monte_feed::{BookOrder, BookUpdate, FeedBookLevel, OrderBookUpdate};
use monte_market_data::live_publish::{
    LiveBookLevel, LiveMarketDataUpdate, LiveSide, live_updates_from_market_data_updates,
};
use std::collections::BTreeMap;

/// Round UTC minute cadence for periodic book snapshots, matching production
/// recorders.
const MINUTE_NS: u64 = 60_000_000_000;

/// One instrument's authoritative book inside its simulated recorder, used to
/// diff incremental updates and emit periodic snapshots.
pub(super) struct RecorderStream {
    state: StreamState,
    /// UTC minute (`at_ns / MINUTE_NS`) of the last snapshot in this recorder
    /// session; `None` until the session's initial snapshot is emitted.
    last_snapshot_minute: Option<u64>,
}

enum StreamState {
    AllSnapshots,
    Levels {
        periodic: bool,
        bids: BTreeMap<u64, (f64, f64)>,
        asks: BTreeMap<u64, (f64, f64)>,
    },
    Orders {
        bids: BTreeMap<u64, (f64, OrderId, f64)>,
        asks: BTreeMap<u64, (f64, OrderId, f64)>,
        next_order_id: u64,
    },
}

impl RecorderStream {
    pub(super) fn for_instrument(instrument: &str) -> Self {
        let state = match SourceExchange::from_instrument(&InstrumentId::from(instrument)) {
            SourceExchange::Hyperliquid
            | SourceExchange::HelloTrade
            | SourceExchange::Upbit
            | SourceExchange::Other(_) => StreamState::AllSnapshots,
            SourceExchange::Coinbase | SourceExchange::Okx | SourceExchange::Lighter => {
                StreamState::Levels {
                    periodic: false,
                    bids: BTreeMap::new(),
                    asks: BTreeMap::new(),
                }
            }
            SourceExchange::Binance
            | SourceExchange::Bitget
            | SourceExchange::Bybit
            | SourceExchange::Cdc
            | SourceExchange::Gate
            | SourceExchange::Kraken
            | SourceExchange::Kucoin
            | SourceExchange::Univ3
            | SourceExchange::Univ4 => StreamState::Levels {
                periodic: true,
                bids: BTreeMap::new(),
                asks: BTreeMap::new(),
            },
            SourceExchange::Kuru
            | SourceExchange::Kuru2
            | SourceExchange::Perpl
            | SourceExchange::Crystal
            | SourceExchange::DatabentoMbo(_) => StreamState::Orders {
                bids: BTreeMap::new(),
                asks: BTreeMap::new(),
                next_order_id: 1,
            },
        };
        Self {
            state,
            last_snapshot_minute: None,
        }
    }

    pub(super) fn is_all_snapshots(&self) -> bool {
        matches!(self.state, StreamState::AllSnapshots)
    }

    pub(super) fn is_seeded(&self) -> bool {
        self.is_all_snapshots() || self.last_snapshot_minute.is_some()
    }

    /// Clear session book state on a recorder restart so the next book event
    /// emits a fresh snapshot.
    pub(super) fn reset(&mut self) {
        self.last_snapshot_minute = None;
        match &mut self.state {
            StreamState::AllSnapshots => {}
            StreamState::Levels { bids, asks, .. } => {
                bids.clear();
                asks.clear();
            }
            StreamState::Orders { bids, asks, .. } => {
                bids.clear();
                asks.clear();
            }
        }
    }

    /// Turn a full public book into this recorder's wire updates, plus an
    /// optional separate minute-boundary snapshot envelope.
    pub(super) fn encode_book(
        &mut self,
        instrument: &str,
        book: &Book,
        at_ns: u64,
    ) -> (Vec<LiveMarketDataUpdate>, Option<Vec<LiveMarketDataUpdate>>) {
        let minute = at_ns / MINUTE_NS;
        match &mut self.state {
            StreamState::AllSnapshots => (vec![flat_book_snapshot(book)], None),
            StreamState::Levels {
                periodic,
                bids,
                asks,
            } => {
                if self.last_snapshot_minute.is_none() {
                    *bids = level_map(&book.bids);
                    *asks = level_map(&book.asks);
                    self.last_snapshot_minute = Some(minute);
                    return (vec![flat_book_snapshot(book)], None);
                }
                let mut deltas = Vec::new();
                diff_level_side(Side::Buy, bids, &book.bids, &mut deltas);
                diff_level_side(Side::Sell, asks, &book.asks, &mut deltas);
                let minute_snapshot = (*periodic && self.last_snapshot_minute != Some(minute))
                    .then(|| {
                        self.last_snapshot_minute = Some(minute);
                        vec![flat_book_snapshot(book)]
                    });
                (deltas, minute_snapshot)
            }
            StreamState::Orders {
                bids,
                asks,
                next_order_id,
            } => {
                if self.last_snapshot_minute.is_none() {
                    *bids = seed_order_side(&book.bids, next_order_id);
                    *asks = seed_order_side(&book.asks, next_order_id);
                    self.last_snapshot_minute = Some(minute);
                    return (recorder_order_snapshot(instrument, bids, asks, at_ns), None);
                }
                let mut diff = OrderDiff::default();
                diff.apply_side(
                    instrument,
                    at_ns,
                    Side::Buy,
                    bids,
                    &book.bids,
                    next_order_id,
                );
                diff.apply_side(
                    instrument,
                    at_ns,
                    Side::Sell,
                    asks,
                    &book.asks,
                    next_order_id,
                );
                let updates = diff.into_updates();
                let minute_snapshot = (self.last_snapshot_minute != Some(minute)).then(|| {
                    self.last_snapshot_minute = Some(minute);
                    recorder_order_snapshot(instrument, bids, asks, at_ns)
                });
                (
                    live_updates_from_market_data_updates(updates),
                    minute_snapshot,
                )
            }
        }
    }
}

fn flat_book_snapshot(book: &Book) -> LiveMarketDataUpdate {
    let levels = |levels: &[(f64, f64)]| {
        levels
            .iter()
            .map(|(price, quantity)| LiveBookLevel::new(*price, *quantity))
            .collect()
    };
    LiveMarketDataUpdate::BookSnapshot {
        bids: levels(&book.bids),
        asks: levels(&book.asks),
    }
}

fn level_map(levels: &[(f64, f64)]) -> BTreeMap<u64, (f64, f64)> {
    levels
        .iter()
        .map(|&(price, quantity)| (price.to_bits(), (price, quantity)))
        .collect()
}

fn diff_level_side(
    side: Side,
    current: &mut BTreeMap<u64, (f64, f64)>,
    next_levels: &[(f64, f64)],
    out: &mut Vec<LiveMarketDataUpdate>,
) {
    let next = level_map(next_levels);
    let live_side = LiveSide::from(side);
    for (bits, &(price, _)) in current.iter() {
        if !next.contains_key(bits) {
            out.push(LiveMarketDataUpdate::BookDelta {
                side: live_side,
                price,
                qty_before: None,
                qty_after: 0.0,
                level: None,
            });
        }
    }
    for (bits, &(price, new_qty)) in &next {
        let old_qty = current.get(bits).map(|(_, qty)| *qty);
        if old_qty != Some(new_qty) {
            out.push(LiveMarketDataUpdate::BookDelta {
                side: live_side,
                price,
                qty_before: None,
                qty_after: new_qty,
                level: None,
            });
        }
    }
    *current = next;
}

fn alloc_order_id(next_order_id: &mut u64) -> OrderId {
    let id = *next_order_id;
    *next_order_id += 1;
    OrderId::from(format!("sim-{id}"))
}

fn seed_order_side(
    levels: &[(f64, f64)],
    next_order_id: &mut u64,
) -> BTreeMap<u64, (f64, OrderId, f64)> {
    levels
        .iter()
        .map(|&(price, quantity)| {
            let id = alloc_order_id(next_order_id);
            (price.to_bits(), (price, id, quantity))
        })
        .collect()
}

fn recorder_order_snapshot(
    instrument: &str,
    bids: &BTreeMap<u64, (f64, OrderId, f64)>,
    asks: &BTreeMap<u64, (f64, OrderId, f64)>,
    at_ns: u64,
) -> Vec<LiveMarketDataUpdate> {
    let bid_levels: Vec<FeedBookLevel> = bids
        .values()
        .rev()
        .map(|(price, id, qty)| FeedBookLevel::new(*price, vec![BookOrder::new(id.clone(), *qty)]))
        .collect();
    let ask_levels: Vec<FeedBookLevel> = asks
        .values()
        .map(|(price, id, qty)| FeedBookLevel::new(*price, vec![BookOrder::new(id.clone(), *qty)]))
        .collect();
    let snapshot = MarketDataUpdate::recorder_book_snapshot(BookSnapshot::new(
        at_ns, instrument, bid_levels, ask_levels,
    ));
    live_updates_from_market_data_updates(vec![snapshot])
}

#[derive(Default)]
struct OrderDiff {
    cancels: Vec<MarketDataUpdate>,
    changes: Vec<MarketDataUpdate>,
    adds: Vec<MarketDataUpdate>,
}

impl OrderDiff {
    fn apply_side(
        &mut self,
        instrument: &str,
        at_ns: u64,
        side: Side,
        current: &mut BTreeMap<u64, (f64, OrderId, f64)>,
        next_levels: &[(f64, f64)],
        next_order_id: &mut u64,
    ) {
        let next = level_map(next_levels);
        for (bits, (price, order_id, old_qty)) in current.iter() {
            if !next.contains_key(bits) {
                self.cancels.push(MarketDataUpdate::order_canceled(
                    instrument,
                    OrderBookUpdate::new(
                        BookUpdate::new(at_ns, side, *price, *old_qty, 0.0),
                        order_id.clone(),
                        0.0,
                    ),
                ));
            }
        }
        let mut updated = BTreeMap::new();
        for (bits, (price, new_qty)) in next {
            if let Some((_, order_id, old_qty)) = current.get(&bits) {
                if *old_qty != new_qty {
                    self.changes.push(MarketDataUpdate::order_changed(
                        instrument,
                        OrderBookUpdate::new(
                            BookUpdate::new(at_ns, side, price, *old_qty, new_qty),
                            order_id.clone(),
                            new_qty,
                        ),
                    ));
                }
                updated.insert(bits, (price, order_id.clone(), new_qty));
            } else {
                let id = alloc_order_id(next_order_id);
                self.adds.push(MarketDataUpdate::order_added(
                    instrument,
                    OrderBookUpdate::new(
                        BookUpdate::new(at_ns, side, price, 0.0, new_qty),
                        id.clone(),
                        new_qty,
                    ),
                ));
                updated.insert(bits, (price, id, new_qty));
            }
        }
        *current = updated;
    }

    /// Cancels run before adds so a moving touch never crosses a resting order
    /// from the previous book.
    fn into_updates(self) -> Vec<MarketDataUpdate> {
        let mut updates =
            Vec::with_capacity(self.cancels.len() + self.changes.len() + self.adds.len());
        updates.extend(self.cancels);
        updates.extend(self.changes);
        updates.extend(self.adds);
        updates
    }
}
