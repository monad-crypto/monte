use super::abi::{address, call, read_uint, signature, uint};
use super::events::{FILL, ORDERS, TRADE};
use super::{
    CrystalLog, CrystalMarketParams, CrystalReceipt, CrystalTransport, MONAD_CHAIN_ID, Result,
    error,
};
use crate::evm_nonce::{NonceSequence, is_nonce_error};
use crate::kuru::{Eip1559Transaction, EvmLocalSigner};
use algo_mm_core::InstrumentId;
use algo_mm_execution::ExecutionError;
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

/// How often polling checks the account's confirmed nonce for another sender.
const OUTSIDE_SENDER_CHECK: Duration = Duration::from_secs(5);
const OUTSIDE_SENDER: &str = "Crystal account nonce used outside this transport";

/// Private keys are supplied explicitly; this type deliberately has no Debug.
pub struct CrystalRpcConfig {
    pub rpc_url: String,
    pub private_key_hex: String,
    pub router_address: String,
    pub confirmations: u64,
    pub gas_limit_cap: u64,
    pub max_fee_per_gas: u128,
    pub max_priority_fee_per_gas: u128,
    pub pending_timeout: Duration,
}

#[derive(Clone)]
struct Pending {
    submitted: Instant,
}

/// Blocking JSON-RPC over HTTP, with errors that never echo the URL (it may
/// embed an API key).
pub(super) struct JsonRpc {
    http: reqwest::blocking::Client,
    url: String,
}

impl JsonRpc {
    pub(super) fn new(url: &str) -> Result<Self> {
        let http = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .map_err(|_| error("cannot build Crystal RPC client"))?;
        Ok(Self {
            http,
            url: url.to_owned(),
        })
    }

    pub(super) fn request(&self, method: &str, params: Value) -> Result<Value> {
        let response = self
            .http
            .post(&self.url)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}))
            .send()
            .map_err(|_| error(format!("Crystal RPC {method} request failed")))?;
        if !response.status().is_success() {
            return Err(error(format!(
                "Crystal RPC {method} HTTP {}",
                response.status()
            )));
        }
        let value: Value = response
            .json()
            .map_err(|_| error("invalid Crystal RPC response"))?;
        if !value["error"].is_null() {
            return Err(error(format!("Crystal RPC {method}: {}", value["error"])));
        }
        value
            .get("result")
            .cloned()
            .ok_or_else(|| error("Crystal RPC result missing"))
    }

    /// `eth_call` against `to` at the latest block.
    fn eth_call(&self, to: &str, data: &[u8]) -> Result<Vec<u8>> {
        let result = self.request(
            "eth_call",
            json!([{"to": to, "data": format!("0x{}", hex::encode(data))}, "latest"]),
        )?;
        hex_data(
            result
                .as_str()
                .ok_or_else(|| error("invalid eth_call result"))?,
        )
    }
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
        let rpc = JsonRpc::new(rpc_url)?;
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

pub struct CrystalRpcTransport {
    rpc: JsonRpc,
    config: CrystalRpcConfig,
    signer: EvmLocalSigner,
    market: String,
    nonces: NonceSequence,
    next_block: u64,
    anchor: Option<(u64, String)>,
    pending: HashMap<String, Pending>,
    uncertain_send: Option<String>,
    /// Set when another sender used this account; the venue then stops.
    fault: Option<ExecutionError>,
    last_outside_sender_check: Option<Instant>,
}

impl CrystalRpcTransport {
    /// Checks chain, market metadata, token decimals, and existing cloid orders.
    /// Does not approve tokens, deposit, or submit any transaction.
    pub fn new(config: CrystalRpcConfig, params: &CrystalMarketParams) -> Result<Self> {
        params.validate()?;
        address(&config.router_address)?;
        if config.confirmations == 0
            || config.gas_limit_cap == 0
            || config.max_fee_per_gas == 0
            || config.max_priority_fee_per_gas > config.max_fee_per_gas
            || config.pending_timeout.is_zero()
        {
            return Err(error("invalid Crystal RPC limits"));
        }
        let signer = EvmLocalSigner::from_private_key_hex(&config.private_key_hex)
            .map_err(|_| error("invalid EVM signing key"))?;
        let rpc = JsonRpc::new(&config.rpc_url)?;
        let mut client = Self {
            rpc,
            config,
            signer,
            market: params.market_address.clone(),
            nonces: NonceSequence::default(),
            next_block: 0,
            anchor: None,
            pending: HashMap::new(),
            uncertain_send: None,
            fault: None,
            last_outside_sender_check: None,
        };
        if client.number("eth_chainId", json!([]))? != MONAD_CHAIN_ID {
            return Err(error("Crystal RPC is not Monad mainnet (143)"));
        }
        client.validate_market(params)?;
        let owner = client.address();
        let user = client.eth_call(call("addressToUserId(address)", &[address(&owner)?]))?;
        let user_id = read_uint(&user)?;
        if user_id != 0 {
            let data = client.eth_call(call(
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
        let next_nonce = client.number("eth_getTransactionCount", json!([owner, "pending"]))?;
        if next_nonce
            != client.number(
                "eth_getTransactionCount",
                json!([client.address(), "latest"]),
            )?
        {
            return Err(error(
                "Crystal account has pending transactions; reconcile them before starting",
            ));
        }
        client.nonces = NonceSequence::starting_at(next_nonce);
        let head = client.number("eth_blockNumber", json!([]))?;
        // Start after the startup head. Replaying older fills could collide with
        // newly allocated cloIds even though those old orders are now closed.
        let block = head;
        let header = client.rpc(
            "eth_getBlockByNumber",
            json!([format!("0x{block:x}"), false]),
        )?;
        client.anchor = Some((block, string(&header, "hash")?.to_owned()));
        client.next_block = block
            .checked_add(1)
            .ok_or_else(|| error("block overflow"))?;
        Ok(client)
    }
    pub fn address(&self) -> String {
        self.signer.address_hex()
    }

    /// The confirmed count can only pass our sequence's end if another sender
    /// used the account; RPC lag can only make it smaller, so this cannot
    /// false-alarm. Throttled to `OUTSIDE_SENDER_CHECK`.
    fn check_outside_sender(&mut self) -> Result<()> {
        if self
            .last_outside_sender_check
            .is_some_and(|checked| checked.elapsed() < OUTSIDE_SENDER_CHECK)
        {
            return Ok(());
        }
        let Some(issued_end) = self.nonces.issued_end() else {
            return Ok(());
        };
        let confirmed =
            self.number("eth_getTransactionCount", json!([self.address(), "latest"]))?;
        self.last_outside_sender_check = Some(Instant::now());
        if confirmed > issued_end {
            let fault = error(format!(
                "{OUTSIDE_SENDER}: confirmed nonce {confirmed}, this transport issued up to {}",
                issued_end.saturating_sub(1)
            ));
            self.fault = Some(fault.clone());
            return Err(fault);
        }
        Ok(())
    }

    fn validate_market(&self, params: &CrystalMarketParams) -> Result<()> {
        let market = ChainMarket::read(&self.rpc, &self.config.router_address, &self.market)?;
        if !market.matches(params) {
            return Err(error("Crystal market parameters differ from chain"));
        }
        Ok(())
    }
    fn eth_call(&self, data: Vec<u8>) -> Result<Vec<u8>> {
        self.rpc.eth_call(&self.config.router_address, &data)
    }
    fn number(&self, method: &str, params: Value) -> Result<u64> {
        parse_u64(
            self.rpc(method, params)?
                .as_str()
                .ok_or_else(|| error("invalid RPC number"))?,
        )
    }
    fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        self.rpc.request(method, params)
    }
}

impl CrystalTransport for CrystalRpcTransport {
    fn fault(&self) -> Option<ExecutionError> {
        self.fault.clone()
    }

    fn send(&mut self, data: Vec<u8>) -> Result<String> {
        if self.uncertain_send.is_some() {
            return Err(error(
                "previous Crystal broadcast is uncertain; reconcile before sending again",
            ));
        }
        if let Some(fault) = &self.fault {
            return Err(fault.clone());
        }
        let gas = self.number("eth_estimateGas",json!([{
            "from":self.address(),"to":self.config.router_address,"data":format!("0x{}",hex::encode(&data)),
            "value":"0x0","maxFeePerGas":format!("0x{:x}",self.config.max_fee_per_gas),
            "maxPriorityFeePerGas":format!("0x{:x}",self.config.max_priority_fee_per_gas)
        }]))?;
        let gas_limit = gas
            .checked_add(gas / 5)
            .ok_or_else(|| error("gas overflow"))?;
        if gas_limit > self.config.gas_limit_cap {
            return Err(error("Crystal estimated gas exceeds configured cap"));
        }
        let word = address(&self.config.router_address)?;
        // The sequence is local: a node's pending count can omit a transaction
        // this transport broadcast moments earlier (see `evm_nonce`).
        let owner = self.address();
        let rpc = &self.rpc;
        let nonce = self.nonces.allocate(|| {
            parse_u64(
                rpc.request("eth_getTransactionCount", json!([owner, "pending"]))?
                    .as_str()
                    .ok_or_else(|| error("invalid RPC number"))?,
            )
        })?;
        let transaction = Eip1559Transaction {
            chain_id: MONAD_CHAIN_ID,
            nonce,
            max_priority_fee_per_gas: self.config.max_priority_fee_per_gas,
            max_fee_per_gas: self.config.max_fee_per_gas,
            gas_limit,
            to: word[12..].try_into().unwrap(),
            value: 0,
            data,
        };
        let signed = match self.signer.sign_eip1559(&transaction) {
            Ok(signed) => signed,
            Err(_) => {
                self.nonces.release(nonce);
                return Err(error("Crystal transaction signing failed"));
            }
        };
        let hash = format!("0x{}", hex::encode(Keccak256::digest(&signed)));
        // Once broadcast starts, failure is ambiguous. Keep the nonce and the
        // local hash instead of issuing a false order rejection.
        self.pending.insert(
            hash.clone(),
            Pending {
                submitted: Instant::now(),
            },
        );
        let result = self.rpc(
            "eth_sendRawTransaction",
            json!([format!("0x{}", hex::encode(signed))]),
        );
        // A nonce error is the node's definite refusal: nothing was broadcast,
        // and this account's sequence no longer matches the chain.
        if let Err(refusal) = &result
            && is_nonce_error(&refusal.to_string())
        {
            self.pending.remove(&hash);
            let fault = error(format!("{OUTSIDE_SENDER}: {refusal}"));
            self.fault = Some(fault.clone());
            return Err(fault);
        }
        if !result.as_ref().is_ok_and(|value| {
            value
                .as_str()
                .is_some_and(|v| v.eq_ignore_ascii_case(&hash))
        }) {
            self.uncertain_send = Some(hash.clone());
        }
        Ok(hash)
    }

    fn poll(&mut self) -> Result<Vec<CrystalReceipt>> {
        self.check_outside_sender()?;
        if let Some((block, hash)) = &self.anchor {
            let header = self.rpc(
                "eth_getBlockByNumber",
                json!([format!("0x{block:x}"), false]),
            )?;
            if string(&header, "hash")? != hash {
                return Err(error(
                    "Crystal confirmed chain reorganization; reconciliation required",
                ));
            }
        }
        let head = self.number("eth_blockNumber", json!([]))?;
        let safe = head
            .checked_sub(self.config.confirmations)
            .ok_or_else(|| error("not enough confirmed blocks"))?;
        let mut pending_by_block: HashMap<u64, Vec<Value>> = HashMap::new();
        for (hash, pending) in &self.pending {
            let receipt = self.rpc("eth_getTransactionReceipt", json!([hash]))?;
            if receipt.is_null() {
                if pending.submitted.elapsed() > self.config.pending_timeout {
                    return Err(error(
                        "Crystal pending transaction timed out; reconcile nonce and receipt before restart",
                    ));
                }
            } else {
                if !string(&receipt, "transactionHash")?.eq_ignore_ascii_case(hash) {
                    return Err(error("Crystal receipt transaction hash mismatch"));
                }
                let block = parse_u64(string(&receipt, "blockNumber")?)?;
                if block < self.next_block {
                    return Err(error(
                        "late Crystal receipt behind event cursor; reconciliation required",
                    ));
                }
                pending_by_block.entry(block).or_default().push(receipt);
            }
        }
        let stop = safe.min(self.next_block.saturating_add(31));
        let mut output = Vec::new();
        let mut anchor = self.anchor.clone();
        for block in self.next_block..=stop {
            let header = self.rpc(
                "eth_getBlockByNumber",
                json!([format!("0x{block:x}"), false]),
            )?;
            let hash = string(&header, "hash")?;
            if let Some((_, prev)) = &anchor {
                if string(&header, "parentHash")? != prev {
                    return Err(error("Crystal block parent mismatch"));
                }
            }
            let timestamp = parse_u64(string(&header, "timestamp")?)?
                .checked_mul(1_000_000_000)
                .ok_or_else(|| error("timestamp overflow"))?;
            let topics: Vec<_> = [ORDERS, FILL, TRADE]
                .iter()
                .map(|s| format!("0x{}", hex::encode(signature(s))))
                .collect();
            let logs = self.rpc("eth_getLogs",json!([{"address":self.config.router_address,"blockHash":hash,"topics":[topics,
                format!("0x{}",hex::encode(address(&self.market)?)),format!("0x{}",hex::encode(address(&self.address())?))]}]))?;
            let mut transactions: BTreeMap<u64, CrystalReceipt> = BTreeMap::new();
            for log in logs
                .as_array()
                .ok_or_else(|| error("invalid Crystal logs result"))?
            {
                if string(log, "blockHash")? != hash {
                    return Err(error("Crystal log block mismatch"));
                }
                let position = parse_u64(string(log, "transactionIndex")?)?;
                let tx = string(log, "transactionHash")?.to_owned();
                let entry = transactions
                    .entry(position)
                    .or_insert_with(|| CrystalReceipt {
                        transaction_hash: tx.clone(),
                        timestamp,
                        success: true,
                        logs: Vec::new(),
                    });
                if entry.transaction_hash != tx {
                    return Err(error("Crystal transaction index mismatch"));
                }
                entry.logs.push(
                    serde_json::from_value(log.clone())
                        .map_err(|_| error("invalid Crystal log"))?,
                );
            }
            for receipt in pending_by_block.remove(&block).unwrap_or_default() {
                if string(&receipt, "blockHash")? != hash {
                    return Err(error("Crystal receipt block mismatch"));
                }
                let position = parse_u64(string(&receipt, "transactionIndex")?)?;
                let status = parse_u64(string(&receipt, "status")?)?;
                if status > 1 {
                    return Err(error("invalid Crystal receipt status"));
                }
                let logs: Vec<CrystalLog> = serde_json::from_value(receipt["logs"].clone())
                    .map_err(|_| error("invalid receipt logs"))?;
                transactions.insert(
                    position,
                    CrystalReceipt {
                        transaction_hash: string(&receipt, "transactionHash")?.to_owned(),
                        timestamp,
                        success: status == 1,
                        logs,
                    },
                );
            }
            for (_, mut receipt) in transactions {
                receipt
                    .logs
                    .sort_by_key(|l| parse_u64(&l.log_index).unwrap_or(u64::MAX));
                output.push(receipt);
            }
            anchor = Some((block, hash.to_owned()));
        }
        // Do not advance any cursor or drop pending hashes until the full poll
        // succeeds. This permits retries without losing earlier blocks.
        for receipt in &output {
            self.pending.remove(&receipt.transaction_hash);
            if self.uncertain_send.as_ref() == Some(&receipt.transaction_hash) {
                self.uncertain_send = None;
            }
        }
        self.anchor = anchor;
        if stop >= self.next_block {
            self.next_block = stop.checked_add(1).ok_or_else(|| error("block overflow"))?;
        }
        Ok(output)
    }
}

fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .ok_or_else(|| error(format!("RPC field {key} missing")))
}
fn parse_u64(value: &str) -> Result<u64> {
    u64::from_str_radix(
        value
            .strip_prefix("0x")
            .ok_or_else(|| error("RPC integer needs 0x"))?,
        16,
    )
    .map_err(|_| error("invalid RPC integer"))
}
fn hex_data(value: &str) -> Result<Vec<u8>> {
    hex::decode(
        value
            .strip_prefix("0x")
            .ok_or_else(|| error("RPC data needs 0x"))?,
    )
    .map_err(|_| error("invalid RPC hex"))
}

#[cfg(test)]
mod tests;
