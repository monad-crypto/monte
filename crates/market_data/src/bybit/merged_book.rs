//! Bybit's book, merged from several depths of the same venue stream.
//!
//! Bybit sends a book at fixed depths, each on its own cadence, for spot and
//! linear alike: 1 level every 10 ms, 50 every 20 ms, 200 every 100 ms and
//! 1000 every 200 ms. No one depth is both deep and fresh: 50 levels of the
//! BTCUSDT perp reach about 1.5 bps, and 1000 levels change only five times a
//! second. The recorder subscribes to several and keeps each depth's book as
//! Bybit specifies it (a snapshot, then deltas), then merges them: each price
//! comes from the most recently generated book whose window reaches it.
//!
//! - A depth's window runs from its best bid down to its lowest bid, and from
//!   its best ask up to its highest ask, and includes everything better than
//!   its best price: a fresher book saying the best bid is 100 says nothing
//!   rests above it. A side holding fewer levels than the depth is the whole
//!   side, and reaches every price.
//! - "Most recently generated" is Bybit's cross sequence `seq`, which Bybit
//!   documents for comparing depths. Arrival order is not: a 1000-level
//!   message often arrives after a shallower one generated later.
//! - Each depth keeps its own book because a truncated book deletes a level
//!   that only left its window. Applied to one shared book, as
//!   hftbacktest's fused depth does, that delete removes a level that is
//!   still resting.
//!
//! Over five minutes of BTC, ETH and MON spot and perp on 2026-10-28, depths
//! reporting the same `seq` agreed on every level they shared, and the merged
//! book's top 50 levels matched the next 1000-level message 54-85% of the
//! time, against at most 11% for the 1000-level book alone.

use crate::level_events::{Level, LevelChange};
use algo_mm_core::Side;
use anyhow::{Result, bail};
use std::collections::BTreeMap;

/// The depths Bybit serves for spot and linear books.
pub(super) const BYBIT_DEPTHS: [u16; 4] = [1, 50, 200, 1000];

/// One depth's `orderbook` message.
pub(super) struct DepthMessage {
    pub depth: u16,
    pub snapshot: bool,
    pub seq: Option<i64>,
    pub update_id: Option<i64>,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
}

/// What a message did to the merged book.
#[derive(Debug, PartialEq)]
pub(super) enum MergedUpdate {
    /// The merged book whole: the first of a session, after a depth deeper
    /// than one restarts from a venue snapshot, and with no levels once every
    /// depth has lost its book.
    Snapshot { bids: Vec<Level>, asks: Vec<Level> },
    /// The levels whose merged quantity changed, zero for a removed level.
    /// Empty when the merged book did not change.
    Changes(Vec<LevelChange>),
}

/// The result of applying one message.
#[derive(Debug, PartialEq)]
pub(super) struct Applied {
    pub update: MergedUpdate,
    /// The message's depth skipped a delta, so its book is dropped until a
    /// new venue snapshot; the recorder resubscribes to get one.
    pub lost_delta: bool,
}

/// Aggregate levels by price. Bybit prices are positive, so ordering their
/// bit patterns orders the prices.
type Levels = BTreeMap<u64, f64>;

struct DepthBook {
    depth: u16,
    bids: Levels,
    asks: Levels,
    /// Whether the book holds a venue snapshot and every delta since.
    synced: bool,
    seq: Option<i64>,
    update_id: Option<i64>,
}

impl DepthBook {
    fn new(depth: u16) -> Self {
        Self {
            depth,
            bids: Levels::new(),
            asks: Levels::new(),
            synced: false,
            seq: None,
            update_id: None,
        }
    }

    /// The lowest bid this book vouches for: its lowest level, or every price
    /// when it holds the whole side.
    fn bid_floor(&self) -> f64 {
        match self.bids.first_key_value() {
            Some((price, _)) if self.bids.len() >= usize::from(self.depth) => {
                f64::from_bits(*price)
            }
            _ => f64::NEG_INFINITY,
        }
    }

    /// The highest ask this book vouches for, as [`Self::bid_floor`].
    fn ask_ceiling(&self) -> f64 {
        match self.asks.last_key_value() {
            Some((price, _)) if self.asks.len() >= usize::from(self.depth) => {
                f64::from_bits(*price)
            }
            _ => f64::INFINITY,
        }
    }
}

pub(super) struct MergedBook {
    /// One book per subscribed depth.
    books: Vec<DepthBook>,
    /// The merged book as last written.
    bids: Levels,
    asks: Levels,
    /// Whether the merged book has been written whole since it was last lost.
    started: bool,
}

impl MergedBook {
    pub(super) fn new(depths: &[u16]) -> Self {
        Self {
            books: depths.iter().copied().map(DepthBook::new).collect(),
            bids: Levels::new(),
            asks: Levels::new(),
            started: false,
        }
    }

    pub(super) fn apply(&mut self, message: DepthMessage) -> Result<Applied> {
        let Some(book) = self
            .books
            .iter_mut()
            .find(|book| book.depth == message.depth)
        else {
            bail!("Bybit orderbook depth {} is not subscribed", message.depth);
        };
        let mut lost_delta = false;
        if message.snapshot {
            book.bids.clear();
            book.asks.clear();
            book.synced = true;
        } else if !book.synced {
            // Deltas still arriving for a book already dropped.
            return Ok(Applied {
                update: MergedUpdate::Changes(Vec::new()),
                lost_delta: false,
            });
        } else if let (Some(previous), Some(update_id)) = (book.update_id, message.update_id)
            && update_id != previous + 1
        {
            book.bids.clear();
            book.asks.clear();
            book.synced = false;
            lost_delta = true;
        }
        if book.synced {
            for level in &message.bids {
                set_level(&mut book.bids, level.price, level.size);
            }
            for level in &message.asks {
                set_level(&mut book.asks, level.price, level.size);
            }
            book.seq = message.seq;
            book.update_id = message.update_id;
        }
        // A shallow book restarting says nothing new about the depth beyond
        // it, and depth 1 sends nothing but venue snapshots.
        let restarted = message.snapshot && message.depth > 1;
        Ok(Applied {
            update: self.merge(restarted),
            lost_delta,
        })
    }

    /// The merged book, best first on each side, as a venue snapshot lists
    /// them; `None` before it has been written whole.
    pub(super) fn image(&self) -> Option<(Vec<Level>, Vec<Level>)> {
        self.started.then(|| {
            (
                self.bids.iter().rev().map(level).collect(),
                self.asks.iter().map(level).collect(),
            )
        })
    }

    /// The `seq` of the freshest book merged in.
    pub(super) fn seq(&self) -> Option<i64> {
        self.books
            .iter()
            .filter(|book| book.synced)
            .filter_map(|book| book.seq)
            .max()
    }

    fn merge(&mut self, restarted: bool) -> MergedUpdate {
        let mut synced = self
            .books
            .iter()
            .filter(|book| book.synced)
            .collect::<Vec<_>>();
        if synced.is_empty() {
            self.bids.clear();
            self.asks.clear();
            let was_started = std::mem::take(&mut self.started);
            return if was_started {
                MergedUpdate::Snapshot {
                    bids: Vec::new(),
                    asks: Vec::new(),
                }
            } else {
                MergedUpdate::Changes(Vec::new())
            };
        }
        // Freshest first. Depths at the same `seq` agree, so which goes first
        // there only has to be fixed: the deeper one.
        synced.sort_by(|a, b| b.seq.cmp(&a.seq).then(b.depth.cmp(&a.depth)));
        let mut bids = Levels::new();
        let mut asks = Levels::new();
        // Prices at or above `covered_bid`, and at or below `covered_ask`,
        // already come from a fresher book.
        let mut covered_bid = f64::INFINITY;
        let mut covered_ask = f64::NEG_INFINITY;
        for book in synced {
            if covered_bid == f64::NEG_INFINITY && covered_ask == f64::INFINITY {
                break;
            }
            bids.extend(levels_below(&book.bids, covered_bid));
            asks.extend(levels_above(&book.asks, covered_ask));
            covered_bid = covered_bid.min(book.bid_floor());
            covered_ask = covered_ask.max(book.ask_ceiling());
        }
        if restarted || !self.started {
            self.started = true;
            self.bids = bids;
            self.asks = asks;
            let (bids, asks) = self.image().expect("just started");
            return MergedUpdate::Snapshot { bids, asks };
        }
        let mut changes = Vec::new();
        side_changes(Side::Buy, &self.bids, &bids, &mut changes);
        side_changes(Side::Sell, &self.asks, &asks, &mut changes);
        self.bids = bids;
        self.asks = asks;
        MergedUpdate::Changes(changes)
    }
}

/// The levels priced below `bound`, which may be infinite.
fn levels_below(side: &Levels, bound: f64) -> impl Iterator<Item = (u64, f64)> + '_ {
    let range = if bound == f64::NEG_INFINITY {
        side.range(..0)
    } else if bound == f64::INFINITY {
        side.range(..)
    } else {
        side.range(..bound.to_bits())
    };
    range.map(|(&price, &size)| (price, size))
}

/// The levels priced above `bound`, which may be infinite.
fn levels_above(side: &Levels, bound: f64) -> impl Iterator<Item = (u64, f64)> + '_ {
    let range = if bound == f64::INFINITY {
        side.range(..0)
    } else if bound == f64::NEG_INFINITY {
        side.range(..)
    } else {
        side.range((bound.to_bits() + 1)..)
    };
    range.map(|(&price, &size)| (price, size))
}

fn set_level(side: &mut Levels, price: f64, size: f64) {
    if size > 0.0 {
        side.insert(price.to_bits(), size);
    } else {
        side.remove(&price.to_bits());
    }
}

/// The changes that turn `old` into `new`, in price order.
fn side_changes(side: Side, old: &Levels, new: &Levels, changes: &mut Vec<LevelChange>) {
    let mut old = old.iter().peekable();
    let mut new = new.iter().peekable();
    loop {
        let change = match (old.peek(), new.peek()) {
            (None, None) => break,
            (Some((old_price, _)), Some((new_price, _))) if old_price < new_price => {
                let (price, _) = old.next().unwrap();
                Some((*price, 0.0))
            }
            (Some((old_price, old_size)), Some((new_price, new_size)))
                if old_price == new_price =>
            {
                let changed = (old_size != new_size).then_some((**new_price, **new_size));
                old.next();
                new.next();
                changed
            }
            (_, Some(_)) => {
                let (price, size) = new.next().unwrap();
                Some((*price, *size))
            }
            (Some(_), None) => {
                let (price, _) = old.next().unwrap();
                Some((*price, 0.0))
            }
        };
        if let Some((price, size)) = change {
            changes.push(LevelChange {
                side,
                price: f64::from_bits(price),
                size,
            });
        }
    }
}

fn level((price, size): (&u64, &f64)) -> Level {
    Level {
        price: f64::from_bits(*price),
        size: *size,
    }
}

#[cfg(test)]
#[path = "merged_book_tests.rs"]
mod tests;
