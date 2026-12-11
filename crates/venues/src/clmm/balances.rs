//! Executor contract balance reads for Uniswap v3 and v4 spot venues.

use crate::evm::EvmError;
use crate::evm::abi::{address_word, encode_call};
use crate::evm::hex::{address_hex, parse_address};
use crate::evm::rpc::JsonRpc;
use crate::wallet_balances::WalletBalance;
use num_bigint::BigUint;

const NATIVE_DECIMALS: u32 = 18;
const MAX_TOKEN_DECIMALS: u8 = 77;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClmmBalanceSource {
    Univ3 {
        pool: String,
        executor: String,
    },
    Univ4 {
        currency0: String,
        currency1: String,
        executor: String,
    },
}

pub(crate) fn read_clmm_executor_balances(
    rpc: &JsonRpc,
    source: &ClmmBalanceSource,
) -> Result<Vec<WalletBalance>, EvmError> {
    match source {
        ClmmBalanceSource::Univ3 { pool, executor } => {
            let token0 = call_address(rpc, pool, "token0()")?;
            let token1 = call_address(rpc, pool, "token1()")?;
            read_pair_balances(rpc, &token0, &token1, executor, false)
        }
        ClmmBalanceSource::Univ4 {
            currency0,
            currency1,
            executor,
        } => read_pair_balances(rpc, currency0, currency1, executor, true),
    }
}

fn read_pair_balances(
    rpc: &JsonRpc,
    token0: &str,
    token1: &str,
    executor: &str,
    reorder_if_inverted: bool,
) -> Result<Vec<WalletBalance>, EvmError> {
    let exec_word = address_word(&parse_address(executor)?);
    let mut balances = Vec::with_capacity(2);
    for token in [token0, token1] {
        if parse_address(token)? == [0; 20] {
            let wei = rpc.hex_u128("eth_getBalance", serde_json::json!([executor, "latest"]))?;
            balances.push(WalletBalance {
                asset: "MON".to_owned(),
                amount: format_decimal(BigUint::from(wei), NATIVE_DECIMALS),
                kind: "deposited".to_owned(),
            });
        } else {
            let raw = rpc.eth_call(token, &encode_call("balanceOf(address)", &[exec_word]))?;
            if raw.len() < 32 {
                return Err(EvmError::new(format!(
                    "balanceOf(address) on {token} returned short data ({} bytes)",
                    raw.len()
                )));
            }
            let decimals = read_decimals(rpc, token)?;
            let symbol = read_symbol(rpc, token).unwrap_or_else(|_| token.to_owned());
            let amount = BigUint::from_bytes_be(&raw[..32]);
            balances.push(WalletBalance {
                asset: symbol,
                amount: format_decimal(amount, decimals),
                kind: "deposited".to_owned(),
            });
        }
    }
    if reorder_if_inverted
        && balances.len() == 2
        && crate::clmm::is_inverted_symbols(
            crate::univ4::definition::VENUE,
            token0,
            &balances[0].asset,
            token1,
            &balances[1].asset,
        )
    {
        balances.swap(0, 1);
    }
    Ok(balances)
}

fn call_address(rpc: &JsonRpc, contract: &str, sig: &str) -> Result<String, EvmError> {
    let data = rpc.eth_call(contract, &encode_call(sig, &[]))?;
    if data.len() < 32 {
        return Err(EvmError::new(format!("{sig} returned short data")));
    }
    let addr: [u8; 20] = data[12..32].try_into().unwrap();
    Ok(address_hex(&addr))
}

fn read_decimals(rpc: &JsonRpc, token: &str) -> Result<u32, EvmError> {
    let data = rpc.eth_call(token, &encode_call("decimals()", &[]))?;
    if data.len() < 32 {
        return Err(EvmError::new("decimals() returned short data"));
    }
    if data[..31].iter().any(|&b| b != 0) || data[31] > MAX_TOKEN_DECIMALS {
        return Err(EvmError::new("decimals() value out of range"));
    }
    Ok(u32::from(data[31]))
}

fn read_symbol(rpc: &JsonRpc, token: &str) -> Result<String, EvmError> {
    let data = rpc.eth_call(token, &encode_call("symbol()", &[]))?;
    crate::evm::market_definition::decode_string(&data).map_err(EvmError::new)
}

fn format_decimal(amount: BigUint, decimals: u32) -> String {
    crate::units::format_biguint_decimal(&amount, decimals)
}

#[cfg(test)]
mod tests {
    use super::*;

    const USDC: &str = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
    const CBBTC: &str = "0xd18b7ec58cdf4876f6afebd3ed1730e4ce10414b";
    const EXECUTOR: &str = "0x00000000000000000000000000000000000000e1";

    const USDC_SYMBOL: &str = "0x\
        0000000000000000000000000000000000000000000000000000000000000020\
        0000000000000000000000000000000000000000000000000000000000000004\
        5553444300000000000000000000000000000000000000000000000000000000";
    const CBBTC_SYMBOL: &str = "0x\
        0000000000000000000000000000000000000000000000000000000000000020\
        0000000000000000000000000000000000000000000000000000000000000005\
        6362425443000000000000000000000000000000000000000000000000000000";
    const SIX: &str = "0x0000000000000000000000000000000000000000000000000000000000000006";
    const EIGHT: &str = "0x0000000000000000000000000000000000000000000000000000000000000008";
    // 50,000 USDC = 50_000_000_000 = 0xba43b7400
    const USDC_BAL: &str = "0x0000000000000000000000000000000000000000000000000000000ba43b7400";
    // 0.5 cbBTC = 50_000_000 = 0x2faf080
    const CBBTC_BAL: &str = "0x0000000000000000000000000000000000000000000000000000000002faf080";

    #[test]
    fn inverted_univ4_balances_return_named_base_first() {
        let reply = |result: &str| ("eth_call", serde_json::json!({ "result": result }));
        let (url, server) = crate::mock_rpc::mock_rpc(vec![
            reply(USDC_BAL),
            reply(SIX),
            reply(USDC_SYMBOL),
            reply(CBBTC_BAL),
            reply(EIGHT),
            reply(CBBTC_SYMBOL),
        ]);
        let rpc = JsonRpc::new(&url, None).unwrap();
        let balances = read_clmm_executor_balances(
            &rpc,
            &ClmmBalanceSource::Univ4 {
                currency0: USDC.to_owned(),
                currency1: CBBTC.to_owned(),
                executor: EXECUTOR.to_owned(),
            },
        )
        .unwrap();
        server.join().unwrap();
        assert_eq!(balances.len(), 2);
        assert_eq!(balances[0].asset, "cbBTC");
        assert_eq!(balances[0].amount, "0.5");
        assert_eq!(balances[1].asset, "USDC");
        assert_eq!(balances[1].amount, "50000");
    }
}
