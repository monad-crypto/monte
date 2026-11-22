//! Crystal's startup checks and log filter on the shared on-chain transport.

use super::abi::{address, call, read_uint, signature, uint};
use super::definition::get_market;
use super::events::{FILL, ORDERS, TRADE};
use super::{CrystalCall, CrystalMarketParams, MONAD_CHAIN_ID, Result, error};
use crate::evm::fees::FeeCaps;
use crate::evm::transport::{
    JsonRpc, LogTopics, RPC_TIMEOUT, RpcTransport, RpcTransportConfig, address_topic,
};
use crate::resting_at_startup::RestingAtStartup;
use algo_mm_core::InstrumentId;
use std::time::Duration;

/// Crystal orders go through the shared on-chain transport.
pub type CrystalRpcTransport = RpcTransport;

/// Private keys are supplied explicitly; this type deliberately has no Debug.
pub struct CrystalRpcConfig {
    pub rpc_url: String,
    pub private_key_hex: String,
    pub router_address: String,
    pub fees: FeeCaps,
    pub pending_timeout: Duration,
}

/// What the router reports for a market, decoded from `getMarket` and the two
/// tokens' `decimals()`.
#[derive(Debug, PartialEq)]
struct ChainMarket {
    market_type: u64,
    base_decimals: u8,
    quote_decimals: u8,
    scale_factor: u128,
    tick_size: u128,
    max_price: u128,
    min_size: u128,
}

impl ChainMarket {
    fn read(rpc: &JsonRpc, router: &str, market: &str) -> Result<Self> {
        let data = rpc.eth_call(router, &call(get_market::SIGNATURE, &[address(market)?]))?;
        if data.len() != get_market::WORDS * 32 {
            return Err(error("Crystal getMarket ABI mismatch"));
        }
        let words: Vec<_> = data.chunks_exact(32).collect();
        let decimals = |word: &[u8]| -> Result<u8> {
            let token = format!("0x{}", hex::encode(&word[12..]));
            let raw = rpc.eth_call(&token, &call("decimals()", &[]))?;
            u8::try_from(read_uint(&raw)?).map_err(|_| error("Crystal token decimals out of range"))
        };
        Ok(Self {
            market_type: u64::try_from(read_uint(words[get_market::MARKET_TYPE])?)
                .map_err(|_| error("Crystal market type out of range"))?,
            quote_decimals: decimals(words[get_market::QUOTE_TOKEN])?,
            base_decimals: decimals(words[get_market::BASE_TOKEN])?,
            scale_factor: read_uint(words[get_market::SCALE_FACTOR])?,
            tick_size: read_uint(words[get_market::TICK_SIZE])?,
            max_price: read_uint(words[get_market::MAX_PRICE])?,
            min_size: read_uint(words[get_market::MIN_SIZE])?,
        })
    }

    fn matches(&self, params: &CrystalMarketParams) -> bool {
        self.market_type == params.market_type
            && self.base_decimals == params.base_decimals
            && self.quote_decimals == params.quote_decimals
            && self.scale_factor == params.scale_factor
            && self.tick_size == params.tick_size
            && self.max_price == params.max_price
            && self.min_size == params.min_size
    }
}

impl CrystalMarketParams {
    /// Read a market's parameters from the router, so configuration cannot
    /// disagree with the chain. Read-only; needs no signing key.
    pub fn fetch(
        rpc_url: &str,
        router_address: &str,
        market_address: &str,
        instrument: InstrumentId,
    ) -> Result<Self> {
        address(router_address)?;
        let rpc = JsonRpc::new(rpc_url, Some(RPC_TIMEOUT))?;
        let market = ChainMarket::read(&rpc, router_address, market_address)?;
        let params = Self {
            instrument,
            market_address: market_address.to_owned(),
            base_decimals: market.base_decimals,
            quote_decimals: market.quote_decimals,
            scale_factor: market.scale_factor,
            tick_size: market.tick_size,
            max_price: market.max_price,
            min_size: market.min_size,
            market_type: market.market_type,
        };
        params.validate()?;
        Ok(params)
    }
}

/// Connect, then check the market metadata and token decimals against
/// `params`. Does not approve tokens, deposit, or submit any transaction;
/// orders the account already rests are cancelled afterwards, through
/// [`RestingCloids`].
pub(super) fn connect(
    config: CrystalRpcConfig,
    params: &CrystalMarketParams,
) -> Result<CrystalRpcTransport> {
    params.validate()?;
    address(&config.router_address)?;
    let CrystalRpcConfig {
        rpc_url,
        private_key_hex,
        router_address,
        fees,
        pending_timeout,
    } = config;
    let market = params.market_address.clone();
    let transport = RpcTransport::connect(
        "Crystal",
        MONAD_CHAIN_ID,
        RpcTransportConfig {
            rpc_url,
            private_key_hex,
            fees,
            pending_timeout,
        },
        router_address.clone(),
        |owner| log_topics(&market, owner),
    )?;
    if !ChainMarket::read(transport.json_rpc(), &router_address, &market)?.matches(params) {
        return Err(error("Crystal market parameters differ from chain"));
    }
    Ok(transport)
}

/// Words in one `ICrystal.Order` as `getAllOrdersByCloid` returns it:
/// `isBuy`, `market`, then six integers, each padded to a word.
const ORDER_WORDS: usize = 8;

/// One order the account rests, as the router lists it by cloid. Side, price,
/// and size are only printed, so an operator can see what was cancelled.
#[derive(Debug)]
#[allow(dead_code)]
pub(super) struct RestingCloid {
    cloid: u16,
    is_buy: bool,
    price: u128,
    size: u128,
}

/// The account's orders on the router at startup, cancelled by cloid in the
/// strategy's market. The router lists cloid orders across every market, so
/// one elsewhere stops startup instead.
pub(super) struct RestingCloids<'a> {
    pub(super) transport: &'a mut RpcTransport,
    pub(super) market: &'a str,
    pub(super) deposited_balances: bool,
}

impl RestingAtStartup for RestingCloids<'_> {
    type Order = RestingCloid;

    fn resting_orders(&mut self) -> Result<Vec<RestingCloid>> {
        let owner = self.transport.address();
        let user = self
            .transport
            .eth_call(&call("addressToUserId(address)", &[address(&owner)?]))?;
        if read_uint(&user)? == 0 {
            // No router user yet, so no order either.
            return Ok(Vec::new());
        }
        let data = self.transport.eth_call(&call(
            "getAllOrdersByCloid(address,uint256)",
            &[address(&owner)?, uint(1024)],
        ))?;
        let orders = decode_cloid_orders(&data)?;
        if let Some((cloid, market, _)) = orders
            .iter()
            .find(|(_, market, _)| !market.eq_ignore_ascii_case(self.market))
        {
            return Err(error(format!(
                "Crystal account rests cloid {cloid} in market {market}, not this strategy's \
                 {}; one wallet trades one strategy",
                self.market
            )));
        }
        Ok(orders.into_iter().map(|(_, _, order)| order).collect())
    }

    fn cancel(&mut self, orders: &[RestingCloid]) -> Result<()> {
        let calls = orders
            .iter()
            .map(|order| {
                let call = CrystalCall::Cancel { cloid: order.cloid };
                Ok((
                    call.encode(self.market, self.deposited_balances)?,
                    call.gas_limit(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        self.transport.send_and_await_receipts(calls)
    }
}

/// `(uint256[] cloids, ICrystal.Order[] userOrders)`, as `(cloid, market,
/// order)` with the market lowercase.
fn decode_cloid_orders(data: &[u8]) -> Result<Vec<(u16, String, RestingCloid)>> {
    let word = |index: usize| {
        let start = index.checked_mul(32).ok_or_else(|| error("ABI overflow"))?;
        data.get(start..start + 32)
            .ok_or_else(|| error("Crystal getAllOrdersByCloid response is short"))
    };
    let at = |index: usize| -> Result<usize> {
        usize::try_from(read_uint(word(index)?)?).map_err(|_| error("ABI offset exceeds usize"))
    };
    let cloids = at(0)? / 32;
    let orders = at(1)? / 32;
    let count = at(cloids)?;
    if at(orders)? != count {
        return Err(error("Crystal getAllOrdersByCloid lists differ in length"));
    }
    (0..count)
        .map(|index| {
            let cloid = u16::try_from(at(cloids + 1 + index)?)
                .map_err(|_| error("Crystal cloid exceeds u16"))?;
            let base = orders + 1 + index * ORDER_WORDS;
            let market = format!("0x{}", hex::encode(&word(base + 1)?[12..]));
            let order = RestingCloid {
                cloid,
                is_buy: read_uint(word(base)?)? != 0,
                price: read_uint(word(base + 2)?)?,
                size: read_uint(word(base + 3)?)?,
            };
            Ok((cloid, market, order))
        })
        .collect()
}

/// This account's order events on this market: any of the three event
/// signatures, then the market, then the owner.
fn log_topics(market: &str, owner: &str) -> Result<LogTopics> {
    Ok(LogTopics(vec![
        [ORDERS, FILL, TRADE]
            .iter()
            .map(|s| format!("0x{}", hex::encode(signature(s))))
            .collect(),
        vec![address_topic(market)?],
        vec![address_topic(owner)?],
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;
    use serde_json::json;

    /// The filter Crystal has always polled with: the event signatures, the
    /// market word, then the owner word.
    #[test]
    fn log_topics_name_the_market_and_owner() {
        let owner = "0x1111111111111111111111111111111111111111";
        let topics = log_topics(super::super::MON_USDC_MARKET, owner).unwrap();
        assert_eq!(topics.0[0].len(), 3);
        assert_eq!(
            topics.0[1],
            [format!(
                "0x{}",
                hex::encode(address(super::super::MON_USDC_MARKET).unwrap())
            )]
        );
        assert_eq!(
            topics.0[2],
            [format!("0x{}", hex::encode(address(owner).unwrap()))]
        );
    }

    fn word(value: u128) -> String {
        format!("{value:064x}")
    }

    fn address_word(address: &str) -> String {
        format!("{:0>64}", address.trim_start_matches("0x"))
    }

    /// `getMarket` decodes by position: quote token, base token, market type, then
    /// scale factor, tick, max price, and min size at words 5 to 8.
    #[test]
    fn fetches_market_parameters_from_the_router() {
        let quote = "0x00000000000000000000000000000000000000aa";
        let base = "0x00000000000000000000000000000000000000bb";
        let mut words = vec![
            address_word(quote),
            address_word(base),
            word(1),
            word(0),
            word(0),
            word(1_000_000_000_000_000_000_000),
            word(1),
            word(1_000_000_000_000_000),
            word(5_000_000),
        ];
        words.resize(14, word(0));
        let (url, server) = mock_rpc(vec![
            (
                "eth_call",
                json!({"result": format!("0x{}", words.concat())}),
            ),
            ("eth_call", json!({"result": format!("0x{}", word(6))})),
            ("eth_call", json!({"result": format!("0x{}", word(18))})),
        ]);

        let params = CrystalMarketParams::fetch(
            &url,
            super::super::DEFAULT_ROUTER,
            super::super::MON_USDC_MARKET,
            InstrumentId::from("CRYSTAL.MONUSDC"),
        )
        .unwrap();

        assert_eq!(params.quote_decimals, 6);
        assert_eq!(params.base_decimals, 18);
        assert_eq!(params.market_type, 1);
        assert_eq!(params.scale_factor, 1_000_000_000_000_000_000_000);
        assert_eq!(params.tick_size, 1);
        assert_eq!(params.max_price, 1_000_000_000_000_000);
        assert_eq!(params.min_size, 5_000_000);
        let calls = server.join().unwrap();
        // The decimals reads go to the token contracts the market names.
        assert_eq!(calls[1][0]["to"], quote);
        assert_eq!(calls[2][0]["to"], base);
    }

    /// `getAllOrdersByCloid`'s return: the cloid list, then the orders, each
    /// `(isBuy, market, price, size, orderType, userId, fillBefore, fillAfter)`.
    fn cloid_orders(orders: &[(u16, bool, &str, u128, u128)]) -> Vec<u8> {
        let word = |value: u128| uint(value).to_vec();
        let mut data = word(0x40);
        data.extend(word(((3 + orders.len()) * 32) as u128));
        data.extend(word(orders.len() as u128));
        for (cloid, ..) in orders {
            data.extend(word(u128::from(*cloid)));
        }
        data.extend(word(orders.len() as u128));
        for (_, is_buy, market, price, size) in orders {
            data.extend(word(u128::from(*is_buy)));
            data.extend(address(market).unwrap());
            for value in [*price, *size, 0, 7, 0, 0] {
                data.extend(word(value));
            }
        }
        data
    }

    #[test]
    fn decodes_the_cloid_orders_the_router_lists() {
        let other = "0x1111111111111111111111111111111111111111";
        let data = cloid_orders(&[
            (3, true, super::super::MON_USDC_MARKET, 21_300, 300),
            (17, false, other, 21_500, 5),
        ]);
        let orders = decode_cloid_orders(&data).unwrap();
        assert_eq!(orders.len(), 2);
        let (cloid, market, order) = &orders[0];
        assert_eq!(*cloid, 3);
        assert!(market.eq_ignore_ascii_case(super::super::MON_USDC_MARKET));
        assert!(order.is_buy);
        assert_eq!((order.price, order.size), (21_300, 300));
        assert_eq!(orders[1].0, 17);
        assert_eq!(orders[1].1, other);
        assert!(!orders[1].2.is_buy);
        // A response cut short of its last order is refused, not read short.
        assert!(decode_cloid_orders(&data[..data.len() - ORDER_WORDS * 32]).is_err());
    }
}
