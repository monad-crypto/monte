//! Perpl's startup checks and log filter on the shared on-chain transport.

use super::abi::{read_u64, read_u128};
use super::events::others_topics;
use super::{PerplMarketParams, Result, error};
use crate::evm::abi::{address_word, encode_call, function_selector, uint_word};
use crate::evm::fees::FeeCaps;
use crate::evm::hex::parse_contract_address;
use crate::evm::transport::{
    JsonRpc, LogTopics, MONAD_CHAIN_ID, RPC_TIMEOUT, RpcTransport, RpcTransportConfig,
};
use algo_mm_core::InstrumentId;
use std::time::Duration;

/// Perpl orders go through the shared on-chain transport.
pub type PerplRpcTransport = RpcTransport;

/// Private keys are supplied explicitly; this type deliberately has no Debug.
pub struct PerplRpcConfig {
    pub rpc_url: String,
    pub private_key_hex: String,
    pub exchange_address: String,
    pub fees: FeeCaps,
    pub pending_timeout: Duration,
}

/// `PerpStatusEnum`'s paused state, in which the exchange takes no orders.
const PAUSED: u64 = 0;

/// What the exchange reports for one perpetual.
#[derive(Debug, PartialEq, Eq)]
struct ChainPerpetual {
    symbol: String,
    price_decimals: u32,
    lot_decimals: u32,
    status: u64,
}

impl ChainPerpetual {
    /// `getPerpetualInfo` returns one tuple holding two strings, so it comes
    /// back as an offset to the tuple, whose head holds the name's and the
    /// symbol's offsets and then the fields in order.
    fn read(rpc: &JsonRpc, exchange: &str, perp_id: u64) -> Result<Self> {
        let data = rpc.eth_call(
            exchange,
            &encode_call(
                "getPerpetualInfo(uint256)",
                &[uint_word(u128::from(perp_id))],
            ),
        )?;
        let word = |offset: usize| -> Result<&[u8]> {
            data.get(offset..offset + 32)
                .ok_or_else(|| error("Perpl getPerpetualInfo ABI mismatch"))
        };
        let usize_at = |offset: usize| -> Result<usize> {
            usize::try_from(read_u64(word(offset)?)?)
                .map_err(|_| error("Perpl getPerpetualInfo ABI mismatch"))
        };
        let tuple = usize_at(0)?;
        let field = |index: usize| tuple + 32 * index;
        let decimals = |index: usize| -> Result<u32> {
            u32::try_from(read_u64(word(field(index))?)?)
                .map_err(|_| error("Perpl decimals out of range"))
        };
        let symbol_at = tuple + usize_at(field(1))?;
        let length = usize_at(symbol_at)?;
        let symbol = data
            .get(symbol_at + 32..symbol_at + 32 + length)
            .ok_or_else(|| error("Perpl getPerpetualInfo ABI mismatch"))?;
        Ok(Self {
            symbol: String::from_utf8_lossy(symbol).into_owned(),
            price_decimals: decimals(2)?,
            lot_decimals: decimals(3)?,
            status: read_u64(word(field(22))?)?,
        })
    }
}

/// The collateral token's decimals, from `getExchangeInfo`.
fn collateral_decimals(rpc: &JsonRpc, exchange: &str) -> Result<u32> {
    let data = rpc.eth_call(exchange, &encode_call("getExchangeInfo()", &[]))?;
    let word = data
        .get(3 * 32..4 * 32)
        .ok_or_else(|| error("Perpl getExchangeInfo ABI mismatch"))?;
    u32::try_from(read_u64(word)?).map_err(|_| error("Perpl collateral decimals out of range"))
}

impl PerplMarketParams {
    /// Read a perpetual's units from the exchange, so configuration cannot
    /// disagree with the chain. Read-only; needs no signing key. Refuses a
    /// perpetual whose symbol does not begin `instrument`'s symbol, which
    /// catches a market ID mapped to the wrong instrument.
    pub fn fetch(
        rpc_url: &str,
        exchange_address: &str,
        perp_id: u64,
        instrument: InstrumentId,
    ) -> Result<Self> {
        parse_contract_address(exchange_address)?;
        let rpc = JsonRpc::new(rpc_url, Some(RPC_TIMEOUT))?;
        let perpetual = ChainPerpetual::read(&rpc, exchange_address, perp_id)?;
        let symbol = instrument
            .as_str()
            .split_once('.')
            .map_or("", |(_, symbol)| symbol);
        if perpetual.symbol.is_empty() || !symbol.starts_with(&perpetual.symbol) {
            return Err(error(format!(
                "Perpl market {perp_id} is {}, not {instrument}",
                if perpetual.symbol.is_empty() {
                    "not listed"
                } else {
                    &perpetual.symbol
                }
            )));
        }
        let params = Self {
            instrument,
            perp_id,
            price_decimals: perpetual.price_decimals,
            lot_decimals: perpetual.lot_decimals,
            collateral_decimals: collateral_decimals(&rpc, exchange_address)?,
        };
        params.validate()?;
        Ok(params)
    }
}

/// The exchange's account for an address, from `getAccountByAddr`: its ID,
/// the collateral its resting orders lock, and whether it is frozen.
struct ChainAccount {
    id: u64,
    locked_balance: u128,
    frozen: bool,
}

/// What `getAccountByAddr` reverts with for an address with no account.
const ACCOUNT_DOES_NOT_EXIST: &str = "AccountDoesNotExist(address)";

impl ChainAccount {
    /// `None` when the address has no account.
    fn read(rpc: &JsonRpc, exchange: &str, owner: &str) -> Result<Option<Self>> {
        let owner = parse_contract_address(owner)?;
        let call = encode_call("getAccountByAddr(address)", &[address_word(&owner)]);
        let data = match rpc.try_eth_call(exchange, &call)? {
            Ok(data) => data,
            Err(revert) if revert.starts_with(&function_selector(ACCOUNT_DOES_NOT_EXIST)) => {
                return Ok(None);
            }
            Err(revert) => {
                return Err(error(format!(
                    "Perpl getAccountByAddr reverted with 0x{}",
                    hex::encode(revert)
                )));
            }
        };
        if data.len() != 9 * 32 {
            return Err(error("Perpl getAccountByAddr ABI mismatch"));
        }
        let words: Vec<_> = data.chunks_exact(32).collect();
        Ok(Some(Self {
            id: read_u64(words[0])?,
            locked_balance: read_u128(words[2])?,
            frozen: read_u64(words[3])? != 0,
        }))
    }
}

/// Connect, then check the perpetual's units against `params` and the
/// signer's exchange account. Returns the transport and the account's ID.
///
/// Refuses an account that does not exist, is frozen, or has collateral
/// locked by resting orders on any perpetual: order entry must start from an
/// empty book. Does not create an account, deposit, or submit any transaction.
pub(super) fn connect(
    config: PerplRpcConfig,
    params: &PerplMarketParams,
) -> Result<(PerplRpcTransport, u64)> {
    params.validate()?;
    let PerplRpcConfig {
        rpc_url,
        private_key_hex,
        exchange_address,
        fees,
        pending_timeout,
    } = config;
    let transport = RpcTransport::connect(
        "Perpl",
        MONAD_CHAIN_ID,
        RpcTransportConfig {
            rpc_url,
            private_key_hex,
            fees,
            pending_timeout,
        },
        exchange_address.clone(),
        |_| Ok(log_topics()),
    )?;
    let perpetual = ChainPerpetual::read(transport.json_rpc(), &exchange_address, params.perp_id)?;
    if perpetual.price_decimals != params.price_decimals
        || perpetual.lot_decimals != params.lot_decimals
        || collateral_decimals(transport.json_rpc(), &exchange_address)?
            != params.collateral_decimals
    {
        return Err(error("Perpl market parameters differ from chain"));
    }
    if perpetual.status == PAUSED {
        return Err(error(format!("Perpl market {} is paused", params.perp_id)));
    }
    let account = ChainAccount::read(
        transport.json_rpc(),
        &exchange_address,
        &transport.address(),
    )?
    .filter(|account| account.id != 0)
    .ok_or_else(|| {
        error(format!(
            "{} has no Perpl account; create one and deposit collateral first",
            transport.address()
        ))
    })?;
    if account.frozen {
        return Err(error(format!("Perpl account {} is frozen", account.id)));
    }
    if account.locked_balance != 0 {
        return Err(error(format!(
            "Perpl account {} has resting orders (collateral locked); cancel them before starting",
            account.id
        )));
    }
    Ok((transport, account.id))
}

/// Logs from any account that can concern this one's orders. None of Perpl's
/// events index a field, so the filter is by event alone and the venue picks
/// out its own account's.
fn log_topics() -> LogTopics {
    LogTopics(vec![others_topics()])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;
    use serde_json::json;

    fn word(value: u128) -> String {
        format!("{value:064x}")
    }

    /// `getPerpetualInfo` for MON as mainnet returns it: the tuple offset,
    /// then the name and symbol offsets, then the fields, then the strings.
    fn perpetual_info(symbol: &str, price_decimals: u128, lot_decimals: u128) -> String {
        let mut head = vec![word(30 * 32), word(32 * 32)];
        head.extend([price_decimals, lot_decimals].map(word));
        head.resize(30, word(0));
        head[22] = word(4);
        let name = "MON Perp";
        let string = |text: &str| {
            format!(
                "{}{:0<64}",
                word(text.len() as u128),
                hex::encode(text.as_bytes())
            )
        };
        format!(
            "0x{}{}{}{}",
            word(32),
            head.concat(),
            string(name),
            string(symbol)
        )
    }

    fn exchange_info(collateral_decimals: u128) -> String {
        format!(
            "0x{}",
            [0, 0, 0, collateral_decimals, 0, 0].map(word).concat()
        )
    }

    #[test]
    fn fetches_a_perpetuals_units_from_the_exchange() {
        let (url, server) = mock_rpc(vec![
            ("eth_call", json!({"result": perpetual_info("MON", 6, 0)})),
            ("eth_call", json!({"result": exchange_info(6)})),
        ]);
        let params = PerplMarketParams::fetch(
            &url,
            super::super::DEFAULT_EXCHANGE,
            10,
            InstrumentId::from("PERPL.MONAUSDP"),
        )
        .unwrap();
        assert_eq!(
            params,
            PerplMarketParams {
                instrument: InstrumentId::from("PERPL.MONAUSDP"),
                perp_id: 10,
                price_decimals: 6,
                lot_decimals: 0,
                collateral_decimals: 6,
            }
        );
        server.join().unwrap();
    }

    /// The exchange reverts with `AccountDoesNotExist` rather than return an
    /// empty account.
    #[test]
    fn an_address_with_no_account_reads_as_none() {
        let owner = "0x000000000000000000000000000000000000dead";
        let revert = format!(
            "0x{}{}",
            hex::encode(function_selector(ACCOUNT_DOES_NOT_EXIST)),
            &word(0xdead)
        );
        let (url, server) = mock_rpc(vec![
            (
                "eth_call",
                json!({"error": {"code": 3, "message": "execution reverted", "data": revert}}),
            ),
            (
                "eth_call",
                json!({"error": {"code": 3, "message": "execution reverted", "data": "0x12345678"}}),
            ),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();
        let exchange = super::super::DEFAULT_EXCHANGE;
        assert!(ChainAccount::read(&rpc, exchange, owner).unwrap().is_none());
        // Any other revert is an error, not a missing account.
        assert!(ChainAccount::read(&rpc, exchange, owner).is_err());
        server.join().unwrap();
    }

    /// A market ID mapped to the wrong instrument would trade one book while
    /// the strategy reads another.
    #[test]
    fn refuses_a_perpetual_that_is_not_the_instrument() {
        let (url, server) = mock_rpc(vec![(
            "eth_call",
            json!({"result": perpetual_info("BTC", 1, 5)}),
        )]);
        let error = PerplMarketParams::fetch(
            &url,
            super::super::DEFAULT_EXCHANGE,
            1,
            InstrumentId::from("PERPL.MONAUSDP"),
        )
        .unwrap_err();
        assert!(error.to_string().contains("is BTC"), "{error}");
        server.join().unwrap();
    }
}
