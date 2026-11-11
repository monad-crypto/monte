//! Kraken's book as the recorder keeps it.
//!
//! Kraken's v2 book channel sends a snapshot on subscribe and then the
//! levels that changed, each message carrying a CRC32 checksum of the top
//! ten levels a side. The recorder keeps the book to verify every message
//! against that checksum before archiving it, to drop the levels that fall
//! outside the subscribed depth (Kraken stops updating them), and to write
//! an image of it every minute that replay seeds from.
//!
//! Prices and quantities are held as integers at the pair's precision, read
//! from the digits Kraken sent, and the checksum hashes those digits as sent,
//! as Kraken's guide specifies, rather than a value formatted back.

use crate::level_events::{Level, LevelChange};
use algo_mm_core::Side;
use anyhow::{Context, Result, bail};
use std::collections::BTreeMap;

/// Levels a side the checksum covers.
const CHECKSUM_LEVELS: usize = 10;
/// The most decimals a price or quantity can carry and still fit `u64` at
/// the sizes Kraken quotes.
const MAX_DECIMALS: u32 = 12;

/// The decimals a pair's prices and quantities are quoted to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Precision {
    price: u32,
    qty: u32,
}

impl Precision {
    pub(crate) fn new(price: u32, qty: u32) -> Result<Self> {
        if price > MAX_DECIMALS || qty > MAX_DECIMALS {
            bail!("Kraken precision {price}/{qty} exceeds {MAX_DECIMALS} decimals");
        }
        Ok(Self { price, qty })
    }

    pub(crate) fn price(&self, text: &str) -> Result<u64> {
        parse_scaled(text, self.price).with_context(|| format!("Kraken price {text}"))
    }

    pub(crate) fn qty(&self, text: &str) -> Result<u64> {
        parse_scaled(text, self.qty).with_context(|| format!("Kraken quantity {text}"))
    }

    pub(crate) fn price_f64(&self, price: u64) -> f64 {
        unscale(price, self.price)
    }

    pub(crate) fn qty_f64(&self, qty: u64) -> f64 {
        unscale(qty, self.qty)
    }
}

/// One level of a book message, at the pair's precision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ScaledLevel {
    pub(crate) side: Side,
    pub(crate) price: u64,
    /// Zero removes the level.
    pub(crate) qty: u64,
    /// What the level adds to the checksum: the price then the quantity as
    /// Kraken sent them, without the decimal point and leading zeros.
    pub(crate) digits: String,
}

impl ScaledLevel {
    /// A level from the text of its price and quantity.
    pub(crate) fn parse(side: Side, price: &str, qty: &str, precision: Precision) -> Result<Self> {
        let price_value = precision.price(price)?;
        let qty_value = precision.qty(qty)?;
        let mut digits = checksum_digits(price, price_value);
        digits.push_str(&checksum_digits(qty, qty_value));
        Ok(Self {
            side,
            price: price_value,
            qty: qty_value,
            digits,
        })
    }
}

/// A value's digits for the checksum: the text without its decimal point and
/// leading zeros. A value in exponent form, which Kraken has not been seen
/// to send, falls back to its integer at the pair's precision.
fn checksum_digits(text: &str, scaled: u64) -> String {
    let text = text.trim();
    if text.contains(['e', 'E']) {
        return scaled.to_string();
    }
    text.replace('.', "").trim_start_matches('0').to_string()
}

pub(crate) struct Book {
    precision: Precision,
    depth: usize,
    /// Quantity and checksum digits, by price.
    bids: BTreeMap<u64, (u64, String)>,
    asks: BTreeMap<u64, (u64, String)>,
}

impl Book {
    pub(crate) fn new(precision: Precision, depth: usize) -> Self {
        Self {
            precision,
            depth,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    pub(crate) fn precision(&self) -> Precision {
        self.precision
    }

    /// Replace the book with a snapshot's levels.
    pub(crate) fn reset(&mut self, levels: &[ScaledLevel]) -> Vec<ScaledLevel> {
        self.bids.clear();
        self.asks.clear();
        self.apply(levels)
    }

    /// Apply a message's levels in order, then drop what fell outside the
    /// subscribed depth. Returns a removal for each level dropped, which the
    /// archive records after the venue's own levels so a replayed book
    /// matches this one.
    pub(crate) fn apply(&mut self, levels: &[ScaledLevel]) -> Vec<ScaledLevel> {
        for level in levels {
            let side = self.side_mut(level.side);
            if level.qty == 0 {
                side.remove(&level.price);
            } else {
                side.insert(level.price, (level.qty, level.digits.clone()));
            }
        }
        let mut dropped = Vec::new();
        while self.bids.len() > self.depth {
            let (price, _) = self.bids.pop_first().expect("a non-empty side");
            dropped.push(ScaledLevel {
                side: Side::Buy,
                price,
                qty: 0,
                digits: String::new(),
            });
        }
        while self.asks.len() > self.depth {
            let (price, _) = self.asks.pop_last().expect("a non-empty side");
            dropped.push(ScaledLevel {
                side: Side::Sell,
                price,
                qty: 0,
                digits: String::new(),
            });
        }
        dropped
    }

    /// Kraken's checksum of the book: CRC32 of the ten best asks from the
    /// lowest, then the ten best bids from the highest, each as its price
    /// then its quantity as sent, with the decimal point and leading zeros
    /// removed.
    pub(crate) fn checksum(&self) -> u32 {
        let mut text = String::new();
        let asks = self.asks.values().take(CHECKSUM_LEVELS);
        let bids = self.bids.values().rev().take(CHECKSUM_LEVELS);
        for (_, digits) in asks.chain(bids) {
            text.push_str(digits);
        }
        crc32fast::hash(text.as_bytes())
    }

    /// Every level, best first, as the archive records a snapshot.
    pub(crate) fn image(&self) -> (Vec<Level>, Vec<Level>) {
        let level = |(price, (qty, _)): (&u64, &(u64, String))| Level {
            price: self.precision.price_f64(*price),
            size: self.precision.qty_f64(*qty),
        };
        (
            self.bids.iter().rev().map(level).collect(),
            self.asks.iter().map(level).collect(),
        )
    }

    pub(crate) fn level_change(&self, level: &ScaledLevel) -> LevelChange {
        LevelChange {
            side: level.side,
            price: self.precision.price_f64(level.price),
            size: self.precision.qty_f64(level.qty),
        }
    }

    fn side_mut(&mut self, side: Side) -> &mut BTreeMap<u64, (u64, String)> {
        match side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        }
    }
}

/// A non-negative decimal as an integer count of `10^-decimals`. Digits past
/// `decimals` must be zeros: anything else means the configured precision is
/// wrong, and the checksum would never match.
fn parse_scaled(text: &str, decimals: u32) -> Result<u64> {
    let text = text.trim();
    if text.contains(['e', 'E']) {
        // Not a form Kraken has been seen to send for book or trade values;
        // read it exactly enough for these precisions rather than fail.
        let value: f64 = text.parse().context("not a number")?;
        if !value.is_finite() || value < 0.0 {
            bail!("not a non-negative number");
        }
        let scaled = (value * 10f64.powi(decimals as i32)).round();
        if scaled >= u64::MAX as f64 {
            bail!("too large");
        }
        return Ok(scaled as u64);
    }
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    if whole.is_empty() && fraction.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        bail!("not a non-negative decimal");
    }
    let (kept, rest) = fraction.split_at(fraction.len().min(decimals as usize));
    if rest.bytes().any(|byte| byte != b'0') {
        bail!("has more than {decimals} decimals");
    }
    let scale = 10u64.pow(decimals);
    let whole = if whole.is_empty() {
        0
    } else {
        whole.parse::<u64>().context("too large")?
    };
    let kept_value = if kept.is_empty() {
        0
    } else {
        kept.parse::<u64>().context("too large")?
    };
    let kept_value = kept_value * 10u64.pow(decimals - kept.len() as u32);
    whole
        .checked_mul(scale)
        .and_then(|value| value.checked_add(kept_value))
        .context("too large")
}

/// The nearest `f64` to the decimal, as one division of two exact values.
fn unscale(value: u64, decimals: u32) -> f64 {
    value as f64 / 10f64.powi(decimals as i32)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn usdc() -> Precision {
        Precision::new(4, 8).unwrap()
    }

    #[test]
    fn decimals_parse_to_exact_integers() {
        let precision = usdc();
        assert_eq!(precision.price("0.9996").unwrap(), 9996);
        assert_eq!(precision.price("1").unwrap(), 10_000);
        assert_eq!(precision.price("1.0").unwrap(), 10_000);
        assert_eq!(precision.price("0.99960000").unwrap(), 9996);
        assert_eq!(
            precision.qty("9513204.27172495").unwrap(),
            951_320_427_172_495
        );
        assert_eq!(precision.qty("0.00000001").unwrap(), 1);
        assert_eq!(precision.qty("1e-08").unwrap(), 1);
        assert_eq!(precision.qty("0").unwrap(), 0);
        assert!(precision.price("0.99965").is_err(), "beyond the precision");
        assert!(precision.price("-1").is_err());
        assert!(precision.price("").is_err());
        assert!(precision.price(".").is_err());
        assert!(precision.price("1.2.3").is_err());
    }

    #[test]
    fn scaled_values_come_back_as_the_nearest_double() {
        let precision = usdc();
        assert_eq!(precision.price_f64(9996), 0.9996);
        assert_eq!(precision.qty_f64(951_320_427_172_495), 9_513_204.271_724_95);
    }

    fn level(side: Side, price: u64, qty: u64) -> ScaledLevel {
        ScaledLevel {
            side,
            price,
            qty,
            digits: format!("{price}{qty}"),
        }
    }

    fn removed(side: Side, price: u64) -> ScaledLevel {
        ScaledLevel {
            side,
            price,
            qty: 0,
            digits: String::new(),
        }
    }

    /// Kraken's worked example: the digits as sent, trailing zeros kept.
    #[test]
    fn checksum_digits_are_the_text_as_sent() {
        let precision = Precision::new(1, 8).unwrap();
        let level = ScaledLevel::parse(Side::Sell, "45281.0", "0.10000000", precision).unwrap();
        assert_eq!(level.digits, "45281010000000");
        assert_eq!(level.price, 452_810);
        assert_eq!(level.qty, 10_000_000);
    }

    #[test]
    fn levels_outside_the_depth_are_dropped_and_reported() {
        let mut book = Book::new(usdc(), 2);
        let dropped = book.reset(&[
            level(Side::Buy, 9996, 5),
            level(Side::Buy, 9995, 5),
            level(Side::Sell, 9997, 5),
            level(Side::Sell, 9998, 5),
        ]);
        assert!(dropped.is_empty());

        // A better bid and a better ask push the worst of each out.
        let dropped = book.apply(&[level(Side::Buy, 9997, 1), level(Side::Sell, 9996, 1)]);
        assert_eq!(
            dropped,
            vec![removed(Side::Buy, 9995), removed(Side::Sell, 9998)]
        );
        let (bids, asks) = book.image();
        let prices = |levels: Vec<Level>| levels.iter().map(|l| l.price).collect::<Vec<_>>();
        assert_eq!(prices(bids), vec![0.9997, 0.9996]);
        assert_eq!(prices(asks), vec![0.9996, 0.9997]);

        // A removal leaves room without reporting anything.
        assert!(book.apply(&[level(Side::Buy, 9997, 0)]).is_empty());
        assert_eq!(book.image().0.len(), 1);
    }

    /// Replay a recorded session as the recorder does, one book a symbol at
    /// the subscribed depth. Returns the messages verified against Kraken's
    /// checksum and the levels dropped for falling outside that depth.
    fn verify_session(messages: &str, markets: &[(&str, Precision)]) -> (usize, usize) {
        let mut books = markets
            .iter()
            .map(|(symbol, precision)| (*symbol, Book::new(*precision, 1000)))
            .collect::<std::collections::HashMap<_, _>>();
        let (mut verified, mut dropped) = (0, 0);
        for line in messages.lines() {
            let Some(message) = super::super::parse_book_message(line).unwrap() else {
                continue;
            };
            for data in message.data {
                let book = books
                    .get_mut(data.symbol.as_str())
                    .unwrap_or_else(|| panic!("a configured symbol, got {}", data.symbol));
                let levels = data.levels(book.precision()).unwrap();
                dropped += if message.snapshot {
                    book.reset(&levels)
                } else {
                    book.apply(&levels)
                }
                .len();
                assert_eq!(book.checksum(), data.checksum, "after {line}");
                verified += 1;
            }
        }
        (verified, dropped)
    }

    /// The checksum Kraken sent with every book message of a recorded
    /// session matches the book built from the messages before it.
    #[test]
    fn the_checksum_matches_kraken_over_a_recorded_session() {
        let (verified, dropped) = verify_session(
            include_str!("../../../../tests/fixtures/kraken/messages.jsonl"),
            &[("USDC/USD", usdc())],
        );
        assert!(verified >= 50, "verified {verified} messages");
        // The pair rests a few hundred levels, well inside the subscription,
        // so nothing ever falls out of it.
        assert_eq!(dropped, 0);
    }

    /// The deep books, which differ from USDC/USD twice over: a price at one
    /// or two decimals has no leading zero for the checksum to strip, and
    /// each side rests at the subscribed depth, so a level falls out of it on
    /// about a third of the messages because Kraken sends the level that
    /// replaced it and not the one that left.
    #[test]
    fn the_checksum_matches_kraken_on_books_at_the_subscribed_depth() {
        let (verified, dropped) = verify_session(
            include_str!("../../../../tests/fixtures/kraken/messages_btc_eth.jsonl"),
            &[
                ("BTC/USD", Precision::new(1, 8).unwrap()),
                ("ETH/USD", Precision::new(2, 8).unwrap()),
            ],
        );
        assert!(verified >= 500, "verified {verified} messages");
        assert!(dropped >= 100, "dropped {dropped} levels");
    }
}
