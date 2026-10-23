use super::abi::{address, read_uint, signature};
use super::{Result, error};
use crate::evm::transport::ChainLog;
use algo_mm_core::Side;

pub(crate) const ORDERS: &str = "OrdersUpdated(address,address,bytes)";
pub(crate) const FILL: &str = "Fill(address,address,uint256,uint256)";
pub(crate) const TRADE: &str = "Trade(address,address,bool,uint256,uint256,uint256,uint256)";

#[derive(Clone, Debug, PartialEq)]
pub enum CrystalEvent {
    Order {
        kind: u8,
        side: Side,
        price: u128,
        id: u64,
        size: u128,
    },
    /// Side is the maker's side. Remaining size is collateral, not base size.
    Fill {
        side: Side,
        price: u128,
        id: u64,
        remaining: u128,
        received: u128,
        paid: u128,
    },
    Trade {
        side: Side,
        amount_in: u128,
        amount_out: u128,
    },
}

pub(crate) fn decode(
    log: &ChainLog,
    router: &str,
    market: &str,
    owner: &str,
) -> Result<Vec<CrystalEvent>> {
    if !log.address.eq_ignore_ascii_case(router) {
        return Ok(Vec::new());
    }
    let Some(topic0) = log.topics.first() else {
        return Ok(Vec::new());
    };
    let is = |name| topic0.eq_ignore_ascii_case(&format!("0x{}", hex::encode(signature(name))));
    // Full receipts also contain Sync, UserRegistered, and other router events.
    if !is(ORDERS) && !is(FILL) && !is(TRADE) {
        return Ok(Vec::new());
    }
    if log.removed {
        return Err(error("removed Crystal log"));
    }
    if log.topics.len() != 3 {
        return Err(error("Crystal event must have three topics"));
    }
    if !log.topics[1].eq_ignore_ascii_case(&format!("0x{}", hex::encode(address(market)?)))
        || !log.topics[2].eq_ignore_ascii_case(&format!("0x{}", hex::encode(address(owner)?)))
    {
        return Ok(Vec::new());
    }
    let data = hex::decode(
        log.data
            .strip_prefix("0x")
            .ok_or_else(|| error("event data needs 0x"))?,
    )
    .map_err(|_| error("invalid Crystal event hex"))?;
    if is(ORDERS) {
        if data.len() < 64 || read_uint(&data[..32])? != 32 {
            return Err(error("invalid OrdersUpdated offset"));
        }
        let length = usize::try_from(read_uint(&data[32..64])?)
            .map_err(|_| error("event length overflow"))?;
        if length % 32 != 0 || length.checked_add(64) != Some(data.len()) {
            return Err(error("invalid OrdersUpdated length"));
        }
        data[64..]
            .chunks_exact(32)
            .map(|word| {
                let (kind, price, id, size) = packed(word)?;
                if kind > 5 {
                    return Err(error("unknown Crystal order update type"));
                }
                Ok(CrystalEvent::Order {
                    kind,
                    side: if kind % 2 == 0 { Side::Buy } else { Side::Sell },
                    price,
                    id,
                    size,
                })
            })
            .collect()
    } else if is(FILL) {
        if data.len() != 64 {
            return Err(error("invalid Fill length"));
        }
        let (kind, price, id, remaining) = packed(&data[..32])?;
        if kind > 1 {
            return Err(error("invalid Fill side"));
        }
        Ok(vec![CrystalEvent::Fill {
            side: if kind == 0 { Side::Sell } else { Side::Buy },
            price,
            id,
            remaining,
            received: u128::from_be_bytes(data[32..48].try_into().unwrap()),
            paid: u128::from_be_bytes(data[48..64].try_into().unwrap()),
        }])
    } else if is(TRADE) {
        if data.len() != 160 {
            return Err(error("invalid Trade length"));
        }
        let flag = read_uint(&data[..32])?;
        if flag > 1 {
            return Err(error("invalid Trade side"));
        }
        Ok(vec![CrystalEvent::Trade {
            side: if flag == 1 { Side::Buy } else { Side::Sell },
            amount_in: read_uint(&data[32..64])?,
            amount_out: read_uint(&data[64..96])?,
        }])
    } else {
        Ok(Vec::new())
    }
}

fn packed(word: &[u8]) -> Result<(u8, u128, u64, u128)> {
    if word.len() != 32 || word[0] & 0xf != 0 {
        return Err(error("invalid packed Crystal event"));
    }
    let mut price = [0; 16];
    price[6..].copy_from_slice(&word[1..11]);
    let mut id = [0; 8];
    id[1..].copy_from_slice(&word[11..18]);
    let mut size = [0; 16];
    size[2..].copy_from_slice(&word[18..]);
    let id = u64::from_be_bytes(id);
    if id >= (1u64 << 51) {
        return Err(error("Crystal order id exceeds 51 bits"));
    }
    Ok((
        word[0] >> 4,
        u128::from_be_bytes(price),
        id,
        u128::from_be_bytes(size),
    ))
}
