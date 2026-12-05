//! An envelope read by hand when its updates are exactly what the exchange
//! recorders write.
//!
//! Serde reads each field of each update through a generic visitor: it
//! matches every key as a string, dispatches every value by type, and grows
//! every list as it goes. For the image of its whole book the Binance
//! recorder publishes every minute, a venue snapshot of tens of thousands of
//! levels, that was most of the live loop's time on the envelope, and every
//! envelope behind it waited. The exchange recorders always
//! write the same bytes for the same update, keys in the same order, so this
//! reads those bytes directly:
//!
//! - `{"price":P,"qty_after":Q,"side":S,"type":"BookDelta"}`
//! - `{"price":P,"quantity":Q,"side":S,"trade_id":T,"type":"Trade"}`, with
//!   or without `trade_id`
//! - `{"asks":[L,...],"bids":[L,...],"type":"BookSnapshot"}`, each level
//!   `{"price":P,"quantity":Q}`, with or without a leading `"order_count":N`
//! - `{"message":M,"type":"Status"}`
//! - `{"type":"RowBoundary"}`
//!
//! where `S` is `"buy"` or `"sell"`, `T` is a printable ASCII string with no
//! escapes or a number, `M` is a printable ASCII string with no escapes, `N`
//! fits a `u32`, and `P` and `Q` are non-negative
//! JSON numbers serde reads in one exact step (see [`Reader::number`]).
//! Anything else, down to a space between tokens, and the caller parses the
//! envelope with serde instead, so the result is always what that parse
//! gives. The header is always serde's: it is short, and is parsed from the
//! payload with the updates cut out.
use super::wire::{FlatLevel, FlatUpdate, WireEnvelope, WireUpdate};
use algo_mm_core::Side;
use serde::de::IgnoredAny;
use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

/// The envelope, if its updates are exactly in the shapes above; `None`
/// sends it to serde.
pub(super) fn parse_envelope(payload: &[u8]) -> Option<WireEnvelope<Vec<WireUpdate>>> {
    let mut reader = Reader {
        bytes: payload,
        at: 0,
    };
    let (updates, start, end) = reader.updates_field()?;
    let mut header = Vec::with_capacity(payload.len() - (end - start) + 2);
    header.extend_from_slice(&payload[..start]);
    header.extend_from_slice(b"[]");
    header.extend_from_slice(&payload[end..]);
    let envelope: WireEnvelope<IgnoredAny> = serde_json::from_slice(&header).ok()?;
    // Serde must find the updates where they were cut out, which it does
    // unless the rest of the payload is not what it seemed.
    envelope.updates.as_ref()?;
    Some(envelope.map_updates(|_| updates))
}

/// Says so on stderr when serde parsed an envelope whose updates are all flat
/// recorder shapes, which [`parse_envelope`] should have taken. A recorder
/// that changes what it writes, even by one optional field, otherwise puts
/// its venue's every envelope back on serde's several times slower parse
/// with nothing to show for it. The envelope still parses as before: failing
/// it would drop a sequence number and hold the feed invalid. Reported once
/// per feed, then at most once per [`FALLBACK_REPORT_INTERVAL`] with how many
/// went unreported.
pub(super) fn report_unexpected_fallback(envelope: &WireEnvelope<Vec<WireUpdate>>, payload: &[u8]) {
    if !is_unexpected_fallback(envelope) {
        return;
    }
    let feed = match (&envelope.feed_id, &envelope.exchange, &envelope.instrument) {
        (Some(feed_id), _, _) => feed_id.clone(),
        (None, Some(exchange), Some(instrument)) => format!("{exchange}.{instrument}"),
        _ => "unknown feed".to_owned(),
    };
    let Some(unreported) = FALLBACK_REPORTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .due(&feed, Instant::now())
    else {
        return;
    };
    let at = rejected_at(payload);
    let context = &payload[at.saturating_sub(80)..(at + 80).min(payload.len())];
    eprintln!(
        "{feed}: live envelope left the hand-read fast path at byte {at} of {}, so serde \
         parsed it, several times slower ({unreported} more since the last report): ...{}...",
        payload.len(),
        String::from_utf8_lossy(context)
    );
}

pub(super) const FALLBACK_REPORT_INTERVAL: Duration = Duration::from_secs(60);

static FALLBACK_REPORTS: Mutex<FallbackReports> = Mutex::new(FallbackReports {
    last: BTreeMap::new(),
});

/// Whether serde's parse holds only shapes the hand reader takes.
pub(super) fn is_unexpected_fallback(envelope: &WireEnvelope<Vec<WireUpdate>>) -> bool {
    envelope.updates.as_deref().is_some_and(|updates| {
        !updates.is_empty()
            && updates
                .iter()
                .all(|update| matches!(update, WireUpdate::Flat(_)))
    })
}

/// Where the hand reader gave up on `payload`.
fn rejected_at(payload: &[u8]) -> usize {
    let mut reader = Reader {
        bytes: payload,
        at: 0,
    };
    let _ = reader.updates_field();
    reader.at
}

/// When each feed last reported a fallback, and how many it has had since.
pub(super) struct FallbackReports {
    pub(super) last: BTreeMap<String, (Instant, u64)>,
}

impl FallbackReports {
    /// Counts a fallback on `feed` and, if one is due to be reported, how
    /// many went unreported before it.
    pub(super) fn due(&mut self, feed: &str, now: Instant) -> Option<u64> {
        match self.last.get_mut(feed) {
            Some((last, unreported)) if now.duration_since(*last) < FALLBACK_REPORT_INTERVAL => {
                *unreported += 1;
                None
            }
            Some((last, unreported)) => {
                *last = now;
                Some(std::mem::take(unreported))
            }
            None => {
                self.last.insert(feed.to_owned(), (now, 0));
                Some(0)
            }
        }
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

/// `10^k` for every `k` the fast path takes, written as the literals serde's
/// own table holds, so a division by one rounds exactly as serde's does.
const POW10: [f64; 23] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18, 1e19, 1e20, 1e21, 1e22,
];

impl<'a> Reader<'a> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.at).copied()
    }

    /// Consumes `literal` if it comes next.
    fn eat(&mut self, literal: &[u8]) -> Option<()> {
        let end = self.at.checked_add(literal.len())?;
        (self.bytes.get(self.at..end)? == literal).then(|| self.at = end)
    }

    /// The top-level object's `updates`, read, with where its value starts
    /// and ends. Every other value is only stepped over; serde reads them.
    fn updates_field(&mut self) -> Option<(Vec<WireUpdate>, usize, usize)> {
        self.eat(b"{")?;
        let mut updates = None;
        if self.eat(b"}").is_some() {
            return None;
        }
        loop {
            let key = self.string()?;
            self.eat(b":")?;
            if key == b"updates" {
                if updates.is_some() {
                    return None;
                }
                let start = self.at;
                let read = self.updates()?;
                updates = Some((read, start, self.at));
            } else {
                self.skip_value(0)?;
            }
            if self.eat(b",").is_none() {
                self.eat(b"}")?;
                break;
            }
        }
        (self.at == self.bytes.len()).then_some(())?;
        updates
    }

    /// A string's contents, which must be printable ASCII with no escapes:
    /// nothing serde could read differently or reject.
    fn string(&mut self) -> Option<&'a [u8]> {
        self.eat(b"\"")?;
        let start = self.at;
        let length = self.bytes[start..]
            .iter()
            .position(|&byte| !(b' '..=b'~').contains(&byte) || byte == b'"' || byte == b'\\')?;
        let end = start + length;
        (self.bytes[end] == b'"').then_some(())?;
        self.at = end + 1;
        Some(&self.bytes[start..end])
    }

    /// Steps over a string, escapes and all, leaving serde to judge it.
    fn skip_string(&mut self) -> Option<()> {
        self.eat(b"\"")?;
        loop {
            match *self.bytes.get(self.at)? {
                b'"' => {
                    self.at += 1;
                    return Some(());
                }
                b'\\' => self.at += 2,
                _ => self.at += 1,
            }
        }
    }

    /// Steps over any value of the header. Serde reads the header again,
    /// so this only has to find where the value ends, which it does exactly
    /// for any JSON with no space between tokens; a space anywhere else
    /// gives `None`. That is what makes the cut serde parses the header from
    /// fall exactly around the top-level `updates`.
    fn skip_value(&mut self, depth: usize) -> Option<()> {
        if depth > 64 {
            return None;
        }
        match self.peek()? {
            b'"' => self.skip_string(),
            b'{' | b'[' => {
                let close = if self.peek()? == b'{' { b'}' } else { b']' };
                self.at += 1;
                if self.eat(&[close]).is_some() {
                    return Some(());
                }
                loop {
                    if close == b'}' {
                        self.skip_string()?;
                        self.eat(b":")?;
                    }
                    self.skip_value(depth + 1)?;
                    if self.eat(b",").is_none() {
                        return self.eat(&[close]);
                    }
                }
            }
            // A number, `true`, `false`, or `null`, none of which holds
            // anything that could end it early.
            b'-' | b'0'..=b'9' | b't' | b'f' | b'n' => {
                let length = self.bytes[self.at..]
                    .iter()
                    .position(|byte| !(byte.is_ascii_alphanumeric() || b"+-.".contains(byte)))
                    .unwrap_or(self.bytes.len() - self.at);
                self.at += length;
                Some(())
            }
            _ => None,
        }
    }

    fn updates(&mut self) -> Option<Vec<WireUpdate>> {
        self.eat(b"[")?;
        let mut updates = Vec::new();
        if self.eat(b"]").is_some() {
            return Some(updates);
        }
        loop {
            updates.push(WireUpdate::Flat(self.update()?));
            if self.eat(b",").is_none() {
                self.eat(b"]")?;
                return Some(updates);
            }
        }
    }

    fn update(&mut self) -> Option<FlatUpdate> {
        if self.eat(b"{\"asks\":").is_some() {
            let asks = self.levels()?;
            self.eat(b",\"bids\":")?;
            let bids = self.levels()?;
            self.eat(b",\"type\":\"BookSnapshot\"}")?;
            return Some(FlatUpdate::BookSnapshot { bids, asks });
        }
        if self.eat(b"{\"type\":\"RowBoundary\"}").is_some() {
            return Some(FlatUpdate::RowBoundary);
        }
        if self.eat(b"{\"message\":").is_some() {
            self.string()?;
            self.eat(b",\"type\":\"Status\"}")?;
            return Some(FlatUpdate::Status);
        }
        self.eat(b"{\"price\":")?;
        let price = self.number()?;
        if self.eat(b",\"qty_after\":").is_some() {
            let qty_after = self.number()?;
            let side = self.side()?;
            self.eat(b",\"type\":\"BookDelta\"}")?;
            return Some(FlatUpdate::BookDelta {
                side,
                price,
                qty_before: None,
                qty_after,
                level: None,
            });
        }
        self.eat(b",\"quantity\":")?;
        let quantity = self.number()?;
        let side = self.side()?;
        if self.eat(b",\"trade_id\":").is_some() {
            match self.peek()? {
                b'"' => {
                    self.string()?;
                }
                b'0'..=b'9' => {
                    self.number()?;
                }
                _ => return None,
            }
        }
        self.eat(b",\"type\":\"Trade\"}")?;
        Some(FlatUpdate::Trade {
            side,
            price,
            quantity,
        })
    }

    fn side(&mut self) -> Option<Side> {
        if self.eat(b",\"side\":\"buy\"").is_some() {
            Some(Side::Buy)
        } else if self.eat(b",\"side\":\"sell\"").is_some() {
            Some(Side::Sell)
        } else {
            None
        }
    }

    fn levels(&mut self) -> Option<Vec<FlatLevel>> {
        self.eat(b"[")?;
        if self.eat(b"]").is_some() {
            return Some(Vec::new());
        }
        // A level is at least `{"price":0,"quantity":0}` and a comma; sizing
        // from that would over-allocate a big book several times, so start
        // from a typical level's length.
        let remaining = self.bytes.len() - self.at;
        let mut levels = Vec::with_capacity((remaining / 2 / 36).clamp(16, 1 << 16));
        loop {
            let order_count = match self.eat(b"{\"order_count\":") {
                Some(()) => {
                    let count = self.order_count()?;
                    self.eat(b",\"price\":")?;
                    Some(count)
                }
                None => {
                    self.eat(b"{\"price\":")?;
                    None
                }
            };
            let price = self.number()?;
            self.eat(b",\"quantity\":")?;
            let quantity = self.number()?;
            self.eat(b"}")?;
            levels.push(FlatLevel {
                price,
                quantity,
                order_count,
            });
            if self.eat(b",").is_none() {
                self.eat(b"]")?;
                return Some(levels);
            }
        }
    }

    /// A level's order count: a plain integer that fits the `u32` a level
    /// holds. Serde rejects a larger one, and so the envelope, too.
    fn order_count(&mut self) -> Option<u64> {
        let start = self.at;
        let mut count: u64 = 0;
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            count = count.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
            self.at += 1;
        }
        let digits = self.at - start;
        if digits == 0 || (digits > 1 && self.bytes[start] == b'0') {
            return None;
        }
        if matches!(self.peek(), Some(b'.' | b'e' | b'E')) {
            return None;
        }
        u32::try_from(count).ok().map(u64::from)
    }

    /// A non-negative JSON number as serde reads it into an `f64`, for the
    /// numbers it reads in one exact step. Serde gathers every digit into a
    /// `u64` significand and takes the power of ten the point and exponent
    /// leave: an integer with neither is the significand, converted, and
    /// anything else is the significand multiplied or divided by that power.
    /// With the power at most 22, both operands are exact and the one step
    /// rounds once, so this does the same step and gets the same bits.
    /// Anything else, including a sign, digits that overflow a `u64`, or a
    /// leading zero serde rejects, gives `None`.
    fn number(&mut self) -> Option<f64> {
        let first = self.peek()?;
        let (significand, integer_digits) = self.digits(0)?;
        if integer_digits == 0 || (first == b'0' && integer_digits > 1) {
            return None;
        }
        let (significand, fraction_digits) = match self.eat(b".") {
            Some(()) => match self.digits(significand)? {
                (_, 0) => return None,
                read => read,
            },
            None => (significand, 0),
        };
        let exponent = match self.peek() {
            Some(b'e' | b'E') => {
                self.at += 1;
                let negative = match self.peek()? {
                    b'-' => {
                        self.at += 1;
                        true
                    }
                    b'+' => {
                        self.at += 1;
                        false
                    }
                    _ => false,
                };
                let (exponent, exponent_digits) = self.digits(0)?;
                if exponent_digits == 0 || exponent > 1_000 {
                    return None;
                }
                let exponent = exponent as i64;
                if negative { -exponent } else { exponent }
            }
            _ if fraction_digits == 0 => return Some(significand as f64),
            _ => 0,
        };
        let power = exponent - fraction_digits as i64;
        let scale = *POW10.get(power.unsigned_abs() as usize)?;
        Some(match power >= 0 {
            true => significand as f64 * scale,
            false => significand as f64 / scale,
        })
    }

    /// Reads digits onto `value`, returning it and how many were read, or
    /// `None` if it overflows a `u64`.
    fn digits(&mut self, mut value: u64) -> Option<(u64, usize)> {
        let start = self.at;
        while let Some(byte @ b'0'..=b'9') = self.peek() {
            value = value.checked_mul(10)?.checked_add(u64::from(byte - b'0'))?;
            self.at += 1;
        }
        Some((value, self.at - start))
    }
}
