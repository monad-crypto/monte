//! Crystal's startup checks and log filter on the shared on-chain transport.

use super::abi::{address, call, read_uint, signature, uint};
use super::events::{FILL, ORDERS, TRADE};
use super::{CrystalMarketParams, MONAD_CHAIN_ID, Result, error};
use crate::evm::fees::FeeCaps;
use crate::evm::transport::{
    JsonRpc, LogTopics, RPC_TIMEOUT, RpcTransport, RpcTransportConfig, address_topic,
};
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
        let data = rpc.eth_call(router, &call("getMarket(address)", &[address(market)?]))?;
        if data.len() != 14 * 32 {
            return Err(error("Crystal getMarket ABI mismatch"));
        }
        let words: Vec<_> = data.chunks_exact(32).collect();
        let decimals = |word: &[u8]| -> Result<u8> {
            let token = format!("0x{}", hex::encode(&word[12..]));
            let raw = rpc.eth_call(&token, &call("decimals()", &[]))?;
            u8::try_from(read_uint(&raw)?).map_err(|_| error("Crystal token decimals out of range"))
        };
        Ok(Self {
            market_type: u64::try_from(read_uint(words[2])?)
                .map_err(|_| error("Crystal market type out of range"))?,
            quote_decimals: decimals(words[0])?,
            base_decimals: decimals(words[1])?,
            scale_factor: read_uint(words[5])?,
            tick_size: read_uint(words[6])?,
            max_price: read_uint(words[7])?,
            min_size: read_uint(words[8])?,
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
/// `params` and refuse an account with existing cloid orders. Does not
/// approve tokens, deposit, or submit any transaction.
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
    let owner = transport.address();
    let user = transport.eth_call(&call("addressToUserId(address)", &[address(&owner)?]))?;
    if read_uint(&user)? != 0 {
        let data = transport.eth_call(&call(
            "getAllOrdersByCloid(address,uint256)",
            &[address(&owner)?, uint(1024)],
        ))?;
        let offset = data
            .get(..32)
            .ok_or_else(|| error("invalid existing-order response"))?;
        let offset = usize::try_from(read_uint(offset)?)
            .map_err(|_| error("invalid existing-order offset"))?;
        let length = data
            .get(
                offset
                    ..offset
                        .checked_add(32)
                        .ok_or_else(|| error("ABI overflow"))?,
            )
            .ok_or_else(|| error("invalid existing-order list"))?;
        if read_uint(length)? != 0 {
            return Err(error(
                "Crystal account has existing cloid orders; reconcile them before starting",
            ));
        }
    }
    Ok(transport)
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
}
