use super::abi::{address, call, read_uint, signature, uint};
use super::events::{FILL, ORDERS, TRADE};
use super::{
    CrystalLog, CrystalMarketParams, CrystalReceipt, CrystalTransport, MONAD_CHAIN_ID, Result,
    SendWaker, error,
};
use crate::evm::fees::{FeeCaps, GasFees};
use crate::evm::hex::parse_hex_u64;
use crate::evm::nonce::{NonceSequence, is_nonce_error};
pub(super) use crate::evm::rpc::JsonRpc;
use crate::evm::sync_send::{MAX_SEND_DURATION, SendOutcome, SignedTransaction, SyncSender};
use crate::kuru::{Eip1559Transaction, EvmLocalSigner};
use algo_mm_core::{ActionLifecycleTimestamps, InstrumentId};
use algo_mm_execution::ExecutionError;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const RPC_TIMEOUT: Duration = Duration::from_secs(20);
/// How often polling checks the account's confirmed nonce for another sender.
const OUTSIDE_SENDER_CHECK: Duration = Duration::from_secs(5);
const OUTSIDE_SENDER: &str = "Crystal account nonce used outside this transport";
/// Blocks one poll loads at most, so catching up never stalls the worker.
const MAX_BLOCKS_PER_POLL: u64 = 32;

/// Private keys are supplied explicitly; this type deliberately has no Debug.
pub struct CrystalRpcConfig {
    pub rpc_url: String,
    pub private_key_hex: String,
    pub router_address: String,
    pub fees: FeeCaps,
    pub pending_timeout: Duration,
}

/// A transaction this transport sent that polling has not returned yet.
struct Pending {
    submitted: Instant,
    /// The newest block seen when it was signed. It lands in a later block,
    /// so polling may load up to this one without missing it.
    after_block: u64,
    state: SendState,
}

enum SendState {
    /// The sync send has not returned.
    InFlight,
    /// The send got no receipt; polling asks for it by hash.
    Unconfirmed,
    /// The receipt, from the send or from polling.
    Executed(Value),
}

/// What a send thread reports when its call returns.
struct Sent {
    hash: String,
    outcome: SendOutcome<Value>,
    timing: ActionLifecycleTimestamps,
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

/// Sends on the shared [`SyncSender`] and reports each transaction as soon as
/// its block executes: there is no wait for confirmations, so a reorg after
/// that is not undone, only detected (the poll then fails). Polling loads
/// blocks in order, and never past a block that a send still in flight could
/// land in, so this account's own transactions and other users' fills of its
/// orders come back in chain order.
pub struct CrystalRpcTransport {
    rpc: JsonRpc,
    config: CrystalRpcConfig,
    fees: GasFees,
    signer: EvmLocalSigner,
    sender: SyncSender,
    sent_tx: mpsc::Sender<Sent>,
    sent_rx: mpsc::Receiver<Sent>,
    waker: Option<SendWaker>,
    market: String,
    next_block: u64,
    anchor: Option<(u64, String)>,
    /// The newest block number seen; a transaction signed now lands after it.
    head: u64,
    pending: HashMap<String, Pending>,
    timings: Vec<(String, ActionLifecycleTimestamps)>,
    /// The last poll left blocks it could have loaded for the next one.
    behind: bool,
    /// Set when a send is refused or another sender used this account; the
    /// venue then stops.
    fault: Option<ExecutionError>,
    last_outside_sender_check: Option<Instant>,
}

impl CrystalRpcTransport {
    /// Checks chain, market metadata, token decimals, and existing cloid orders.
    /// Does not approve tokens, deposit, or submit any transaction.
    pub fn new(config: CrystalRpcConfig, params: &CrystalMarketParams) -> Result<Self> {
        params.validate()?;
        address(&config.router_address)?;
        if config.fees.validate().is_err() {
            return Err(error("invalid Crystal RPC limits"));
        }
        if config.pending_timeout <= MAX_SEND_DURATION {
            return Err(error(format!(
                "Crystal pending timeout must exceed {}s, the longest a send can run",
                MAX_SEND_DURATION.as_secs()
            )));
        }
        let signer = EvmLocalSigner::from_private_key_hex(&config.private_key_hex)
            .map_err(|_| error("invalid EVM signing key"))?;
        let mut client = Self::unchecked(config, signer, params.market_address.clone())?;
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
        client.sender.start_nonces_at(next_nonce);
        let head = client.number("eth_blockNumber", json!([]))?;
        // Start after the startup head. Replaying older fills could collide with
        // newly allocated cloIds even though those old orders are now closed.
        let block = head;
        let header = client.rpc(
            "eth_getBlockByNumber",
            json!([format!("0x{block:x}"), false]),
        )?;
        client.anchor = Some((block, string(&header, "hash")?.to_owned()));
        client.head = block;
        client.next_block = block
            .checked_add(1)
            .ok_or_else(|| error("block overflow"))?;
        Ok(client)
    }

    /// A transport with no startup checks run and no nonce sequence started.
    fn unchecked(config: CrystalRpcConfig, signer: EvmLocalSigner, market: String) -> Result<Self> {
        let rpc = JsonRpc::new(config.rpc_url.clone(), Some(RPC_TIMEOUT))?;
        let sender = SyncSender::new("Crystal", &config.rpc_url, NonceSequence::default())?;
        let (sent_tx, sent_rx) = mpsc::channel();
        Ok(Self {
            fees: GasFees::start(config.fees, &rpc)?,
            rpc,
            config,
            signer,
            sender,
            sent_tx,
            sent_rx,
            waker: None,
            market,
            next_block: 0,
            anchor: None,
            head: 0,
            pending: HashMap::new(),
            timings: Vec::new(),
            behind: false,
            fault: None,
            last_outside_sender_check: None,
        })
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
        let Some(issued_end) = self.sender.issued_end() else {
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
        Ok(self.rpc.eth_call(&self.config.router_address, &data)?)
    }
    fn number(&self, method: &str, params: Value) -> Result<u64> {
        Ok(self.rpc.hex_u64(method, params)?)
    }
    /// A JSON result, with a null result (such as a receipt not yet mined) as
    /// `Value::Null`.
    fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        Ok(self
            .rpc
            .nullable::<Value>(method, params)?
            .unwrap_or(Value::Null))
    }

    /// Take in what finished sends reported. A refused send never lands, but
    /// any refusal stops the transport, as it does on Kuru.
    fn collect_sent(&mut self) -> Result<()> {
        while let Ok(Sent {
            hash,
            outcome,
            timing,
        }) = self.sent_rx.try_recv()
        {
            self.timings.push((hash.clone(), timing));
            let Some(pending) = self.pending.get_mut(&hash) else {
                continue;
            };
            match outcome {
                SendOutcome::Receipt(receipt) if is_full_receipt(&receipt) => {
                    pending.state = SendState::Executed(receipt)
                }
                // Polling places a receipt in its block by hash and index;
                // without them, ask for the full receipt.
                SendOutcome::Receipt(_) | SendOutcome::Unconfirmed => {
                    pending.state = SendState::Unconfirmed
                }
                SendOutcome::Refused(refusal) => {
                    self.pending.remove(&hash);
                    // A nonce error means this account's sequence no longer
                    // matches the chain.
                    let fault = if is_nonce_error(&refusal.message) {
                        error(format!("{OUTSIDE_SENDER}: {}", refusal.message))
                    } else {
                        error(format!("Crystal send refused: {}", refusal.message))
                    };
                    self.fault.get_or_insert(fault);
                }
            }
        }
        self.fault.clone().map_or(Ok(()), Err)
    }

    /// The `eth_getLogs` topics for this account's order events on this market:
    /// any of the three event signatures, then the market, then the owner.
    fn log_filter(&self) -> Result<Value> {
        let signatures: Vec<_> = [ORDERS, FILL, TRADE]
            .iter()
            .map(|s| format!("0x{}", hex::encode(signature(s))))
            .collect();
        Ok(json!([
            signatures,
            format!("0x{}", hex::encode(address(&self.market)?)),
            format!("0x{}", hex::encode(address(&self.address())?)),
        ]))
    }

    /// Whether `eth_getLogs` with `filter` returns `log`.
    fn matches_filter(&self, log: &Value, filter: &Value) -> bool {
        let same = |a: &Value, b: &Value| {
            a.as_str()
                .zip(b.as_str())
                .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b))
        };
        let topics = &log["topics"];
        same(&log["address"], &json!(self.config.router_address))
            && filter[0]
                .as_array()
                .is_some_and(|signatures| signatures.iter().any(|s| same(&topics[0], s)))
            && same(&topics[1], &filter[1])
            && same(&topics[2], &filter[2])
    }

    /// Ask for the receipts of sends that got none, and check every pending
    /// transaction's deadline. Returns the receipts by block, and the last
    /// block polling may load without passing a transaction still unaccounted
    /// for.
    fn pending_receipts(&mut self, head: u64) -> Result<(HashMap<u64, Vec<Value>>, u64)> {
        let unconfirmed: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, pending)| matches!(pending.state, SendState::Unconfirmed))
            .map(|(hash, _)| hash.clone())
            .collect();
        for hash in unconfirmed {
            let receipt = self.rpc("eth_getTransactionReceipt", json!([hash]))?;
            if !receipt.is_null()
                && let Some(pending) = self.pending.get_mut(&hash)
            {
                pending.state = SendState::Executed(receipt);
            }
        }
        let mut by_block: HashMap<u64, Vec<Value>> = HashMap::new();
        let mut limit = head;
        for (hash, pending) in &self.pending {
            let SendState::Executed(receipt) = &pending.state else {
                if pending.submitted.elapsed() > self.config.pending_timeout {
                    return Err(error(
                        "Crystal pending transaction timed out; reconcile nonce and receipt before restart",
                    ));
                }
                limit = limit.min(pending.after_block);
                continue;
            };
            if !string(receipt, "transactionHash")?.eq_ignore_ascii_case(hash) {
                return Err(error("Crystal receipt transaction hash mismatch"));
            }
            let block = parse_hex_u64(string(receipt, "blockNumber")?)?;
            if block < self.next_block {
                return Err(error(
                    "late Crystal receipt behind event cursor; reconciliation required",
                ));
            }
            by_block.entry(block).or_default().push(receipt.clone());
        }
        Ok((by_block, limit))
    }
}

impl CrystalTransport for CrystalRpcTransport {
    fn fault(&self) -> Option<ExecutionError> {
        self.fault.clone()
    }

    fn send(&mut self, data: Vec<u8>, gas_limit: u64) -> Result<String> {
        if let Some(fault) = &self.fault {
            return Err(fault.clone());
        }
        let (max_fee_per_gas, max_priority_fee_per_gas) = self.fees.current();
        let word = address(&self.config.router_address)?;
        // The sequence is local: a node's pending count can omit a transaction
        // this transport sent moments earlier (see `evm::nonce`).
        let (rpc, owner) = (&self.rpc, self.address());
        let nonce = self
            .sender
            .next_nonce(|| rpc.hex_u64("eth_getTransactionCount", json!([owner, "pending"])))?;
        let transaction = Eip1559Transaction {
            chain_id: MONAD_CHAIN_ID,
            nonce,
            max_priority_fee_per_gas,
            max_fee_per_gas,
            gas_limit,
            to: word[12..].try_into().unwrap(),
            value: 0,
            data,
        };
        let raw = match self.signer.sign_eip1559(&transaction) {
            Ok(raw) => raw,
            Err(_) => {
                self.sender.release_nonce(nonce);
                return Err(error("Crystal transaction signing failed"));
            }
        };
        let signed = SignedTransaction::new(raw, nonce);
        let hash = signed.hash.clone();
        let (sent, waker, sent_hash) = (self.sent_tx.clone(), self.waker.clone(), hash.clone());
        let started = self
            .sender
            .send(signed, format!("nonce {nonce}"), move |outcome, timing| {
                let _ = sent.send(Sent {
                    hash: sent_hash,
                    outcome,
                    timing,
                });
                if let Some(waker) = waker {
                    waker();
                }
            });
        if let Err(refused) = started {
            // Nothing was sent, but the sender only refuses once sends have
            // stopped completing.
            let fault = error(format!("Crystal send not started: {refused}"));
            self.fault = Some(fault.clone());
            return Err(fault);
        }
        self.pending.insert(
            hash.clone(),
            Pending {
                submitted: Instant::now(),
                after_block: self.head,
                state: SendState::InFlight,
            },
        );
        Ok(hash)
    }

    fn poll(&mut self) -> Result<Vec<CrystalReceipt>> {
        self.collect_sent()?;
        self.check_outside_sender()?;
        if let Some((block, hash)) = &self.anchor {
            let header = self.rpc(
                "eth_getBlockByNumber",
                json!([format!("0x{block:x}"), false]),
            )?;
            if string(&header, "hash")? != hash {
                return Err(error(
                    "Crystal chain reorganization; reconciliation required",
                ));
            }
        }
        let head = self.number("eth_blockNumber", json!([]))?;
        // Nodes behind a load balancer can disagree; keep the newest seen.
        self.head = self.head.max(head);
        let (mut pending_by_block, limit) = self.pending_receipts(head)?;
        let stop = limit.min(self.next_block.saturating_add(MAX_BLOCKS_PER_POLL - 1));
        let mut output = Vec::new();
        let mut anchor = self.anchor.clone();
        let mut loaded = None;
        // Set when a block is not ready on the node that answered, to retry soon.
        let mut retry = false;
        for block in self.next_block..=stop {
            let header = self.rpc(
                "eth_getBlockByNumber",
                json!([format!("0x{block:x}"), false]),
            )?;
            if header.is_null() {
                // Behind a load balancer, this node has not seen the head yet.
                retry = true;
                break;
            }
            let hash = string(&header, "hash")?;
            if let Some((_, prev)) = &anchor
                && string(&header, "parentHash")? != prev
            {
                return Err(error("Crystal block parent mismatch"));
            }
            let receipts = pending_by_block.remove(&block).unwrap_or_default();
            let stale: Vec<String> = receipts
                .iter()
                .filter(|receipt| receipt["blockHash"].as_str() != Some(hash))
                .filter_map(|receipt| receipt["transactionHash"].as_str().map(str::to_owned))
                .collect();
            if !stale.is_empty() {
                // The node that ran the send saw another block at this height.
                // Ask for those receipts again rather than trust either.
                for hash in stale {
                    if let Some(pending) = self.pending.get_mut(&hash) {
                        pending.state = SendState::Unconfirmed;
                    }
                }
                retry = true;
                break;
            }
            let timestamp = parse_hex_u64(string(&header, "timestamp")?)?
                .checked_mul(1_000_000_000)
                .ok_or_else(|| error("timestamp overflow"))?;
            let filter = self.log_filter()?;
            let logs = self.rpc(
                "eth_getLogs",
                json!([{"address": self.config.router_address, "blockHash": hash, "topics": filter}]),
            )?;
            let logs = logs
                .as_array()
                .ok_or_else(|| error("invalid Crystal logs result"))?;
            // A node answers `[]` for a block hash it does not have, so an empty
            // answer is only trusted once the block is behind the head, and
            // never when this account's own receipt has a log it should match.
            let ours_logged = receipts.iter().any(|receipt| {
                receipt["logs"]
                    .as_array()
                    .is_some_and(|logs| logs.iter().any(|log| self.matches_filter(log, &filter)))
            });
            if logs.is_empty() && (block >= head || ours_logged) {
                retry = ours_logged;
                break;
            }
            let mut transactions: BTreeMap<u64, CrystalReceipt> = BTreeMap::new();
            for log in logs {
                if string(log, "blockHash")? != hash {
                    return Err(error("Crystal log block mismatch"));
                }
                let position = parse_hex_u64(string(log, "transactionIndex")?)?;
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
            for receipt in receipts {
                let position = parse_hex_u64(string(&receipt, "transactionIndex")?)?;
                let status = parse_hex_u64(string(&receipt, "status")?)?;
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
                    .sort_by_key(|l| parse_hex_u64(&l.log_index).unwrap_or(u64::MAX));
                output.push(receipt);
            }
            anchor = Some((block, hash.to_owned()));
            loaded = Some(block);
        }
        // Do not advance any cursor or drop pending hashes until the full poll
        // succeeds. This permits retries without losing earlier blocks.
        for receipt in &output {
            self.pending.remove(&receipt.transaction_hash);
        }
        self.anchor = anchor;
        if let Some(block) = loaded {
            self.next_block = block
                .checked_add(1)
                .ok_or_else(|| error("block overflow"))?;
        }
        // More can load now if this poll hit its block cap, a block was not
        // ready on the node that answered, or a receipt is for a block this
        // node has not reached. A send still in flight wakes the worker itself
        // when it returns.
        self.behind = retry
            || (loaded == Some(stop) && stop < limit)
            || pending_by_block.keys().any(|&block| block > head);
        Ok(output)
    }

    fn send_timings(&mut self) -> Vec<(String, ActionLifecycleTimestamps)> {
        // A refusal recorded here surfaces through `fault`.
        let _ = self.collect_sent();
        std::mem::take(&mut self.timings)
    }

    fn on_send_done(&mut self, waker: SendWaker) {
        self.waker = Some(waker);
    }

    fn behind(&self) -> bool {
        self.behind
    }
}

/// Whether a receipt has every field polling reads.
fn is_full_receipt(receipt: &Value) -> bool {
    [
        "transactionHash",
        "blockNumber",
        "blockHash",
        "transactionIndex",
        "status",
    ]
    .iter()
    .all(|key| receipt[key].is_string())
        && receipt["logs"].is_array()
}

fn string<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .ok_or_else(|| error(format!("RPC field {key} missing")))
}
#[cfg(test)]
mod tests;
