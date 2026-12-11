//! Aftermath Perpetuals order events, decoded from their BCS contents.
//!
//! The layouts are the `events` module's structs as published on Sui mainnet.
//! Move event types keep the package that first defined them, so
//! [`EVENTS_MODULE`] names that original package whichever upgrade a
//! transaction called.
//!
//! Every decoder consumes its whole payload and fails on leftover bytes, so a
//! layout change in a package upgrade stops the recorder instead of
//! misreading fields.

use std::fmt;

use monte_core::Side;

use crate::sui_bcs::{DecodeError, Reader};

/// The module whose events drive a market's book, with the package that
/// defines their types.
pub const EVENTS_MODULE: &str =
    "0x3ec740df8428aa9c93aaef7f8cc1542ac3194fd014826b51bfe245346d64efc7::events";

/// Decimals of a raw order price and of a raw size.
pub const RAW_DECIMALS: u32 = 9;
const RAW_SCALE: f64 = 1e9;
const IFIXED_SCALE: f64 = 1e18;

/// A market's clearing house object ID (`ch_id`), which names the market.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct MarketId(pub [u8; 32]);

impl MarketId {
    /// Parses a `0x`-prefixed, 64-digit object ID.
    pub fn from_hex(text: &str) -> Option<Self> {
        let digits = text.strip_prefix("0x")?;
        let mut bytes = [0u8; 32];
        hex::decode_to_slice(digits, &mut bytes).ok()?;
        Some(Self(bytes))
    }
}

impl fmt::Display for MarketId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "0x{}", hex::encode(self.0))
    }
}

impl fmt::Debug for MarketId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MarketId({self})")
    }
}

/// A signed 18-decimal fixed-point number, carried on chain as a `u256` in
/// two's complement. Fees, PnL, and mark prices use it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct IFixed(pub [u8; 32]);

impl IFixed {
    pub fn is_negative(&self) -> bool {
        self.0[31] & 0x80 != 0
    }

    /// The value as a float. Exact to an `f64`'s 53 bits, which covers every
    /// price and per-fill amount; the raw bytes stay available for more.
    pub fn to_f64(&self) -> f64 {
        let mut limbs = [0u64; 4];
        for (limb, chunk) in limbs.iter_mut().zip(self.0.chunks_exact(8)) {
            *limb = u64::from_le_bytes(chunk.try_into().expect("chunk of 8"));
        }
        let negative = self.is_negative();
        if negative {
            // Two's complement negate: invert, then add one.
            let mut carry = true;
            for limb in &mut limbs {
                let (value, overflowed) = (!*limb).overflowing_add(u64::from(carry));
                *limb = value;
                carry = overflowed;
            }
        }
        let magnitude = limbs.iter().rev().fold(0.0, |acc, limb| {
            acc * 18_446_744_073_709_551_616.0 + *limb as f64
        });
        let value = magnitude / IFIXED_SCALE;
        if negative { -value } else { value }
    }
}

impl fmt::Debug for IFixed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IFixed({})", self.to_f64())
    }
}

/// A raw 9-decimal price or size as a float.
pub fn raw_to_f64(raw: u64) -> f64 {
    raw as f64 / RAW_SCALE
}

/// The side an order rests on, read off its ID.
///
/// An ask's ID is `price << 64 | counter`; a bid's is
/// `(price ^ u64::MAX) << 64 | counter`. Either way a smaller ID has higher
/// priority, and the top bit tells the sides apart for any price below 2^63.
pub fn order_side(order_id: u128) -> Side {
    if order_id >> 127 == 0 {
        Side::Sell
    } else {
        Side::Buy
    }
}

/// The raw 9-decimal limit price encoded in an order ID.
pub fn order_price_raw(order_id: u128) -> u64 {
    let bits = (order_id >> 64) as u64;
    match order_side(order_id) {
        Side::Sell => bits,
        Side::Buy => !bits,
    }
}

/// The book-wide counter in an order ID: time priority within a price.
pub fn order_counter(order_id: u128) -> u64 {
    order_id as u64
}

/// An order's remaining size now rests on the book.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PostedOrder {
    pub market: MarketId,
    pub account_id: u64,
    pub order_id: u128,
    pub client_order_id: Option<u64>,
    /// The size posted: what was left of the order after any immediate fills.
    pub order_size: u64,
    pub reduce_only: bool,
    pub expiration_timestamp_ms: Option<u64>,
    pub integrator_id: Option<u32>,
    pub integrator_fee_rate: u32,
    pub mark_price: IFixed,
    /// The book price after the event, raw; `None` when a side is empty.
    pub book_price: Option<u64>,
}

/// A resting order left the book without trading.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanceledOrder {
    pub market: MarketId,
    pub account_id: u64,
    /// The size that was still resting.
    pub size: u64,
    pub order_id: u128,
    pub client_order_id: Option<u64>,
    /// The contract's reason code, kept as emitted.
    pub cancelation_reason: u8,
    pub book_price: Option<u64>,
}

/// One resting order a taker matched against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilledMakerOrder {
    pub market: MarketId,
    pub maker_account_id: u64,
    pub taker_account_id: u64,
    pub order_id: u128,
    pub client_order_id: Option<u64>,
    pub filled_size: u64,
    /// What still rests after the fill; zero when the order left the book.
    pub remaining_size: u64,
    /// Size the match removed without trading it.
    pub canceled_size: u64,
    pub cancelation_reason: Option<u8>,
    pub pnl: IFixed,
    /// Negative is a rebate.
    pub maker_fees: IFixed,
    pub mark_price: IFixed,
    pub integrator_id: Option<u32>,
    pub integrator_fee_paid_usd: IFixed,
}

/// Every resting order one taker action matched, in match order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilledMakerOrders {
    pub fills: Vec<FilledMakerOrder>,
    pub book_price: Option<u64>,
}

/// The taker's side of a match: totals over the makers it filled.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FilledTakerOrder {
    pub market: MarketId,
    pub taker_account_id: u64,
    pub taker_pnl: IFixed,
    pub taker_fees: IFixed,
    pub integrator_id: Option<u32>,
    pub integrator_fee_paid_usd: IFixed,
    /// Base the taker sold into bids.
    pub base_asset_delta_ask: IFixed,
    pub quote_asset_delta_ask: IFixed,
    /// Base the taker bought from asks.
    pub base_asset_delta_bid: IFixed,
    pub quote_asset_delta_bid: IFixed,
    pub mark_price: IFixed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PerpsEvent {
    PostedOrder(PostedOrder),
    CanceledOrder(CanceledOrder),
    FilledMakerOrders(FilledMakerOrders),
    FilledTakerOrder(FilledTakerOrder),
}

/// Decodes one Move event, given its full type and BCS contents.
///
/// `Ok(None)` is an event that does not change a book or print a trade:
/// another package's, or one of this module's account, funding, and
/// collateral events.
pub fn decode_event(event_type: &str, contents: &[u8]) -> Result<Option<PerpsEvent>, DecodeError> {
    let Some(name) = event_type
        .strip_prefix(EVENTS_MODULE)
        .and_then(|rest| rest.strip_prefix("::"))
    else {
        return Ok(None);
    };
    let mut reader = Reader::new(contents);
    let event = match name {
        "PostedOrder" => PerpsEvent::PostedOrder(posted_order(&mut reader)?),
        "CanceledOrder" => PerpsEvent::CanceledOrder(canceled_order(&mut reader)?),
        "FilledMakerOrders" => PerpsEvent::FilledMakerOrders(FilledMakerOrders {
            fills: reader.vector(filled_maker_order)?,
            book_price: reader.option(Reader::u64)?,
        }),
        "FilledTakerOrder" => PerpsEvent::FilledTakerOrder(filled_taker_order(&mut reader)?),
        _ => return Ok(None),
    };
    reader.finish()?;
    Ok(Some(event))
}

fn market_id(reader: &mut Reader<'_>) -> Result<MarketId, DecodeError> {
    reader.bytes32().map(MarketId)
}

fn ifixed(reader: &mut Reader<'_>) -> Result<IFixed, DecodeError> {
    reader.bytes32().map(IFixed)
}

fn posted_order(reader: &mut Reader<'_>) -> Result<PostedOrder, DecodeError> {
    Ok(PostedOrder {
        market: market_id(reader)?,
        account_id: reader.u64()?,
        order_id: reader.u128()?,
        client_order_id: reader.option(Reader::u64)?,
        order_size: reader.u64()?,
        reduce_only: reader.bool()?,
        expiration_timestamp_ms: reader.option(Reader::u64)?,
        integrator_id: reader.option(Reader::u32)?,
        integrator_fee_rate: reader.u32()?,
        mark_price: ifixed(reader)?,
        book_price: reader.option(Reader::u64)?,
    })
}

fn canceled_order(reader: &mut Reader<'_>) -> Result<CanceledOrder, DecodeError> {
    Ok(CanceledOrder {
        market: market_id(reader)?,
        account_id: reader.u64()?,
        size: reader.u64()?,
        order_id: reader.u128()?,
        client_order_id: reader.option(Reader::u64)?,
        cancelation_reason: reader.u8()?,
        book_price: reader.option(Reader::u64)?,
    })
}

fn filled_maker_order(reader: &mut Reader<'_>) -> Result<FilledMakerOrder, DecodeError> {
    Ok(FilledMakerOrder {
        market: market_id(reader)?,
        maker_account_id: reader.u64()?,
        taker_account_id: reader.u64()?,
        order_id: reader.u128()?,
        client_order_id: reader.option(Reader::u64)?,
        filled_size: reader.u64()?,
        remaining_size: reader.u64()?,
        canceled_size: reader.u64()?,
        cancelation_reason: reader.option(Reader::u8)?,
        pnl: ifixed(reader)?,
        maker_fees: ifixed(reader)?,
        mark_price: ifixed(reader)?,
        integrator_id: reader.option(Reader::u32)?,
        integrator_fee_paid_usd: ifixed(reader)?,
    })
}

fn filled_taker_order(reader: &mut Reader<'_>) -> Result<FilledTakerOrder, DecodeError> {
    Ok(FilledTakerOrder {
        market: market_id(reader)?,
        taker_account_id: reader.u64()?,
        taker_pnl: ifixed(reader)?,
        taker_fees: ifixed(reader)?,
        integrator_id: reader.option(Reader::u32)?,
        integrator_fee_paid_usd: ifixed(reader)?,
        base_asset_delta_ask: ifixed(reader)?,
        quote_asset_delta_ask: ifixed(reader)?,
        base_asset_delta_bid: ifixed(reader)?,
        quote_asset_delta_bid: ifixed(reader)?,
        mark_price: ifixed(reader)?,
    })
}
