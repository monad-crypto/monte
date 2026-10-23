//! Perpl market units and the exchange calls order entry sends.

use super::{Result, error};
use crate::evm::abi::{Word, encode_call, uint_word, word_to_u64, word_to_u128};
use crate::units::to_raw;
use algo_mm_core::{InstrumentId, Side};

/// One perpetual's units, read from the exchange at startup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PerplMarketParams {
    pub instrument: InstrumentId,
    /// The exchange's `perpId`, the instrument's native ID.
    pub perp_id: u64,
    pub price_decimals: u32,
    pub lot_decimals: u32,
    pub collateral_decimals: u32,
}

/// The exchange stores a price in 32 bits and a lot in 40.
const MAX_PRICE: u128 = u32::MAX as u128;
const MAX_LOT: u128 = (1 << 40) - 1;

impl PerplMarketParams {
    pub fn validate(&self) -> Result<()> {
        if !self.instrument.as_str().starts_with("PERPL.")
            || self.price_decimals > 18
            || self.lot_decimals > 18
            || self.collateral_decimals > 18
        {
            return Err(error("invalid Perpl market parameters"));
        }
        Ok(())
    }

    /// `price` in the perpetual's price units, refused unless exact.
    pub fn raw_price(&self, price: f64) -> Result<u128> {
        let raw = to_raw(price, self.price_decimals)
            .map_err(|e| error(format!("Perpl price {price} {e}")))?;
        if raw == 0 || raw > MAX_PRICE {
            return Err(error(format!("Perpl price {price} is out of range")));
        }
        Ok(raw)
    }

    /// `quantity` in the perpetual's lot units, refused unless exact.
    pub fn raw_lot(&self, quantity: f64) -> Result<u128> {
        let raw = to_raw(quantity, self.lot_decimals)
            .map_err(|e| error(format!("Perpl size {quantity} {e}")))?;
        if raw == 0 || raw > MAX_LOT {
            return Err(error(format!("Perpl size {quantity} is out of range")));
        }
        Ok(raw)
    }

    pub(crate) fn price(&self, raw: u128) -> f64 {
        raw as f64 / 10f64.powi(self.price_decimals as i32)
    }
    pub(crate) fn lot(&self, raw: u128) -> f64 {
        raw as f64 / 10f64.powi(self.lot_decimals as i32)
    }
    pub(crate) fn collateral(&self, raw: u128) -> f64 {
        raw as f64 / 10f64.powi(self.collateral_decimals as i32)
    }
}

/// Monad charges the gas limit, not gas used, so these track the least each
/// call needed in simulation against mainnet (October 2026: about 300k to
/// place, 250k to change, 210k to cancel, and 270k plus 115k per maker for an
/// IOC), with headroom for colder state.
const PLACE_GAS: u64 = 450_000;
const CHANGE_GAS: u64 = 400_000;
const CANCEL_GAS: u64 = 300_000;
const IOC_GAS: u64 = 1_500_000;
/// Makers one IOC may match, which bounds its gas. Zero would let the exchange
/// substitute its own limit of 1,000.
pub(crate) const IOC_MAX_MATCHES: u128 = 8;
/// The share of negative PnL the exchange may settle from collateral, in
/// basis points; the SDK's default.
const MAX_NEG_PNL_COLLAT_BPS: u128 = 1000;

/// The exchange's `OrderDescEnum`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OrderDescType {
    OpenLong = 0,
    OpenShort = 1,
    Cancel = 4,
    Change = 6,
}

impl OrderDescType {
    pub(crate) fn open(side: Side) -> Self {
        match side {
            Side::Buy => Self::OpenLong,
            Side::Sell => Self::OpenShort,
        }
    }
}

/// One order request, in raw units. Orders open or add to a position on their
/// side, which also reduces or flips the opposite position; they never expire.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PerplCall {
    /// A post-only limit order.
    Place {
        side: Side,
        price: u128,
        lot: u128,
    },
    Ioc {
        side: Side,
        price: u128,
        lot: u128,
    },
    Cancel {
        order_id: u64,
    },
    /// Move a resting order to a new price and size in place, keeping its ID.
    Change {
        order_id: u64,
        price: u128,
        lot: u128,
    },
}

impl PerplCall {
    /// The gas limit to send this call with.
    pub fn gas_limit(&self) -> u64 {
        match self {
            Self::Place { .. } => PLACE_GAS,
            Self::Ioc { .. } => IOC_GAS,
            Self::Cancel { .. } => CANCEL_GAS,
            Self::Change { .. } => CHANGE_GAS,
        }
    }

    pub(crate) fn desc_type(&self) -> OrderDescType {
        match self {
            Self::Place { side, .. } | Self::Ioc { side, .. } => OrderDescType::open(*side),
            Self::Cancel { .. } => OrderDescType::Cancel,
            Self::Change { .. } => OrderDescType::Change,
        }
    }

    /// `execOrders` with this one request, which must not revert the
    /// transaction when it fails: the exchange then logs why instead, which a
    /// reverted transaction cannot say.
    ///
    /// `desc_id` comes back in the request's log, which ties the log to this
    /// call; `leverage_hdths` is the leverage in hundredths.
    pub fn encode(&self, perp_id: u64, desc_id: u64, leverage_hdths: u128) -> Vec<u8> {
        let (order_id, price, lot, post_only, ioc, max_matches) = match *self {
            Self::Place { price, lot, .. } => (0, price, lot, true, false, 0),
            Self::Ioc { price, lot, .. } => (0, price, lot, false, true, IOC_MAX_MATCHES),
            Self::Cancel { order_id } => (order_id, 0, 0, false, false, 0),
            Self::Change {
                order_id,
                price,
                lot,
            } => (order_id, price, lot, true, false, 0),
        };
        let order_desc: [Word; 15] = [
            uint_word(u128::from(desc_id)),
            uint_word(u128::from(perp_id)),
            uint_word(self.desc_type() as u128),
            uint_word(u128::from(order_id)),
            uint_word(price),
            uint_word(lot),
            // expiryBlock: never.
            uint_word(0),
            uint_word(u128::from(post_only)),
            // fillOrKill
            uint_word(0),
            uint_word(u128::from(ioc)),
            uint_word(max_matches),
            uint_word(leverage_hdths),
            // lastExecutionBlock: none.
            uint_word(0),
            // amountCNS: only collateral operations move any.
            uint_word(0),
            uint_word(MAX_NEG_PNL_COLLAT_BPS),
        ];
        let mut words = vec![
            // The array's offset, revertOnFail, then the array: its length and
            // the one static tuple inline.
            uint_word(64),
            uint_word(0),
            uint_word(1),
        ];
        words.extend(order_desc);
        encode_call(EXEC_ORDERS, &words)
    }
}

pub(crate) const EXEC_ORDERS: &str = "execOrders((uint256,uint256,uint8,uint256,uint256,uint256,uint256,bool,bool,bool,uint256,uint256,uint256,uint256,uint256)[],bool)";

pub(crate) fn read_u64(word: &[u8]) -> Result<u64> {
    word_to_u64(word).ok_or_else(|| error("Perpl ABI integer exceeds u64"))
}

pub(crate) fn read_u128(word: &[u8]) -> Result<u128> {
    word_to_u128(word).ok_or_else(|| error("Perpl ABI integer exceeds u128"))
}
