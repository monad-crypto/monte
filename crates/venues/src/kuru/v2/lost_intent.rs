//! A KURU2 intent whose Relay reply was lost, resolved from the chain.
//!
//! A send that fails after the request may have reached Relay (a timeout, a
//! reset once connected) is ambiguous: Relay may have broadcast the intent.
//! Resending could land it twice, since Relay does not deduplicate. Instead
//! the worker waits until the intent's deadline has passed, after which it can
//! no longer land, and reads what happened.
//!
//! Every read is pinned to one finalized block stamped after the deadline.
//! The host clock passing the deadline is not enough: a node behind the chain
//! would not yet have the block the intent landed in, and would read as if it
//! never ran. A finalized block past the deadline holds every block the intent
//! could have landed in, and pinning the reads to it keeps a load-balanced
//! node that lacks it from answering from an older view (it errors instead).
//!
//! - The trading wallet's `lastSeenOrderNonce` is below the intent's nonce:
//!   it never ran, and never will. A wallet intent that ran and failed is
//!   rolled back with its nonce, so it reads the same way, and correctly: it
//!   changed nothing on the book.
//! - Otherwise the wallet ran it, and logged it: the transaction is the one
//!   whose wallet log carries the intent's nonce and `clientOrderId`. Its
//!   receipt then reads like any other.
//!
//! Anything else (no finalized block past the deadline in time, a nonce used
//! with no such log, a failed read) stays the fatal it was, and the shutdown
//! sweep cleans up.

use super::intent::IntentHeader;
use super::shutdown::BLOCK_TIME_MARGIN;
use super::*;
use crate::evm::abi::function_selector;
use serde::Deserialize;
use serde_json::Value;

/// Topic of the log the trading wallet emits for each intent it runs, with
/// `(market, clientOrderId, nonce)` as data. Read from mainnet receipts
/// (e.g. `0x8a276bc9…` from wallet `0xa25a1d29…`); the event is not in the
/// ABI this crate carries.
const WALLET_INTENT_RAN_TOPIC0: &str =
    "0xb297136c1c3bba76101123d6e6d6fcb9e67b1a074c9d04a9e8079c12d0d715b1";

/// Blocks per `eth_getLogs` call, and how many calls back from the anchor
/// block to look. At Monad's block time that covers well over a minute; the
/// intent was signed about `deadline + margin` (about 12s) earlier.
const LOG_WINDOW_BLOCKS: u64 = 100;
const LOG_WINDOWS: u64 = 3;

/// How long to wait, once the host clock is past the deadline, for the node's
/// finalized block to be too. A node further behind than this is fatal.
const CHAIN_CATCH_UP: Duration = Duration::from_secs(10);
/// How often to read the finalized block while waiting for it.
const CATCH_UP_POLL: Duration = Duration::from_millis(500);

/// What became of an intent whose Relay reply was lost.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum LostIntent {
    /// The wallet ran it in `tx_hash`.
    Ran { tx_hash: String },
    /// It never ran, and is past its deadline, so it never will.
    NeverRan,
}

/// Wait until `header`'s intent can no longer land, then read what became of
/// it. `wallet` is the trading key that signed it.
pub(super) fn resolve_lost_intent(
    rpc: &JsonRpc,
    wallet: &str,
    header: &IntentHeader,
) -> Result<LostIntent, KuruClientError> {
    // Only so the first read usually finds the chain past the deadline; the
    // reads themselves check that it is.
    let quiet_at = UNIX_EPOCH + Duration::from_secs(header.deadline) + BLOCK_TIME_MARGIN;
    if let Ok(wait) = quiet_at.duration_since(SystemTime::now()) {
        thread::sleep(wait);
    }
    read_lost_intent(rpc, wallet, header, CHAIN_CATCH_UP)
}

/// [`resolve_lost_intent`] once the deadline has passed, waiting up to
/// `catch_up` for the node's finalized block to pass it too.
fn read_lost_intent(
    rpc: &JsonRpc,
    wallet: &str,
    header: &IntentHeader,
    catch_up: Duration,
) -> Result<LostIntent, KuruClientError> {
    let anchor = finalized_block_past(rpc, header.deadline, catch_up)?;
    let at = format!("0x{anchor:x}");
    let last_seen = rpc
        .eth_call_at(wallet, &function_selector("lastSeenOrderNonce()"), &at)?
        .get(..32)
        .and_then(word_to_u128)
        .ok_or_else(|| KuruClientError::new("KURU2 lastSeenOrderNonce is missing"))?;
    if last_seen < u128::from(header.nonce) {
        return Ok(LostIntent::NeverRan);
    }
    for window in 0..LOG_WINDOWS {
        let to_block = anchor.saturating_sub(window * LOG_WINDOW_BLOCKS);
        let from_block = to_block.saturating_sub(LOG_WINDOW_BLOCKS - 1);
        let logs: Vec<Value> = rpc.call(
            "eth_getLogs",
            json!([{
                "address": wallet,
                "topics": [WALLET_INTENT_RAN_TOPIC0],
                "fromBlock": format!("0x{from_block:x}"),
                "toBlock": format!("0x{to_block:x}"),
            }]),
        )?;
        if let Some(tx_hash) = logs.iter().find_map(|log| intent_log_tx(log, header)) {
            return Ok(LostIntent::Ran { tx_hash });
        }
        if from_block == 0 {
            break;
        }
    }
    Err(KuruClientError::new(format!(
        "wallet {wallet} used nonce {} (last seen {last_seen}) but no intent log of it was \
         found in the {} blocks to {anchor}",
        header.nonce,
        LOG_WINDOWS * LOG_WINDOW_BLOCKS
    )))
}

#[derive(Deserialize)]
struct BlockHead {
    number: String,
    timestamp: String,
}

/// The number of the node's finalized block once its timestamp is past
/// `deadline`, reading it again until `catch_up` has passed. Strictly past:
/// a block stamped at the deadline could still have run the intent.
fn finalized_block_past(
    rpc: &JsonRpc,
    deadline: u64,
    catch_up: Duration,
) -> Result<u64, KuruClientError> {
    let give_up = Instant::now() + catch_up;
    loop {
        let head: BlockHead = rpc.call("eth_getBlockByNumber", json!(["finalized", false]))?;
        let (number, timestamp) = (
            parse_hex_u64(&head.number)?,
            parse_hex_u64(&head.timestamp)?,
        );
        if timestamp > deadline {
            return Ok(number);
        }
        if Instant::now() >= give_up {
            return Err(KuruClientError::new(format!(
                "the node's finalized block {number} (timestamp {timestamp}) is not past the \
                 intent deadline {deadline}"
            )));
        }
        thread::sleep(CATCH_UP_POLL);
    }
}

/// The transaction of `log`, if it is the wallet's log of `header`'s intent.
fn intent_log_tx(log: &Value, header: &IntentHeader) -> Option<String> {
    let data = decode_hex_data(log["data"].as_str()?).ok()?;
    let ours = data.get(32..64)? == header.client_order_id.as_slice()
        && data.get(64..96).and_then(word_to_u128)? == u128::from(header.nonce);
    ours.then(|| log["transactionHash"].as_str().map(str::to_owned))
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;

    const WALLET: &str = "0xa25a1d296c4d87d03709f0835175ff790811418a";
    const DEADLINE: u64 = 1_794_749_920;
    /// The finalized block the reads are pinned to, once one is past
    /// `DEADLINE`.
    const ANCHOR: &str = "0x74cc22c";

    fn header(nonce: u64) -> IntentHeader {
        IntentHeader {
            account_id: 54,
            market: [0x81; 20],
            auth_nonce: 0,
            nonce,
            deadline: DEADLINE,
            client_order_id: [0x7e; 32],
        }
    }

    fn finalized(number: &str, timestamp: u64) -> (&'static str, Value) {
        (
            "eth_getBlockByNumber",
            json!({"result": {"number": number, "timestamp": format!("0x{timestamp:x}")}}),
        )
    }

    fn word(value: u128) -> Value {
        json!({"result": format!("0x{value:064x}")})
    }

    fn intent_log(client_order_id: [u8; 32], nonce: u64, tx_hash: &str) -> Value {
        json!({
            "address": WALLET,
            "topics": [WALLET_INTENT_RAN_TOPIC0],
            "data": format!(
                "0x{}{}{nonce:064x}",
                "00".repeat(12) + &"81".repeat(20),
                hex::encode(client_order_id),
            ),
            "transactionHash": tx_hash,
        })
    }

    #[test]
    fn an_intent_whose_nonce_the_wallet_never_saw_never_ran() {
        let (url, server) = mock_rpc(vec![
            finalized(ANCHOR, DEADLINE + 1),
            ("eth_call", word(1_794_749_910_790)),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let lost =
            read_lost_intent(&rpc, WALLET, &header(1_794_749_910_791), Duration::ZERO).unwrap();

        assert_eq!(lost, LostIntent::NeverRan);
        let params = server.join().unwrap();
        assert_eq!(params[0], json!(["finalized", false]));
        assert_eq!(params[1][0]["to"], WALLET);
        // Read at the finalized block past the deadline, not at `latest`.
        assert_eq!(params[1][1], ANCHOR);
    }

    /// A node whose finalized block is not yet past the deadline may not have
    /// the block the intent landed in: its nonce is not read until it is.
    #[test]
    fn the_nonce_is_read_only_once_a_finalized_block_is_past_the_deadline() {
        let (url, server) = mock_rpc(vec![
            // Stamped at the deadline: the intent could still have run in it.
            finalized("0x74cc22a", DEADLINE),
            finalized(ANCHOR, DEADLINE + 1),
            ("eth_call", word(1_794_749_910_790)),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let lost = read_lost_intent(
            &rpc,
            WALLET,
            &header(1_794_749_910_791),
            Duration::from_secs(5),
        )
        .unwrap();

        assert_eq!(lost, LostIntent::NeverRan);
        let params = server.join().unwrap();
        assert_eq!(params[2][1], ANCHOR);
    }

    #[test]
    fn a_node_whose_finalized_block_stays_before_the_deadline_is_an_error() {
        let (url, server) = mock_rpc(vec![finalized(ANCHOR, DEADLINE - 3)]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let error =
            read_lost_intent(&rpc, WALLET, &header(1_794_749_910_791), Duration::ZERO).unwrap_err();

        assert!(
            error.to_string().contains("not past the intent deadline"),
            "{error}"
        );
        // The nonce was never read.
        assert_eq!(server.join().unwrap().len(), 1);
    }

    #[test]
    fn an_intent_the_wallet_ran_is_found_by_its_log() {
        let nonce = 1_794_749_910_791;
        let (url, server) = mock_rpc(vec![
            finalized(ANCHOR, DEADLINE + 1),
            ("eth_call", word(u128::from(nonce))),
            (
                "eth_getLogs",
                json!({"result": [
                    // Another intent of the same call's orders, and another
                    // nonce with the same `clientOrderId`: neither is ours.
                    intent_log([0x11; 32], nonce, "0xother"),
                    intent_log([0x7e; 32], nonce - 1, "0xearlier"),
                    intent_log([0x7e; 32], nonce, "0x8a276bc9"),
                ]}),
            ),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let lost = read_lost_intent(&rpc, WALLET, &header(nonce), Duration::ZERO).unwrap();

        assert_eq!(
            lost,
            LostIntent::Ran {
                tx_hash: "0x8a276bc9".to_owned()
            }
        );
        let params = server.join().unwrap();
        // The log search counts back from the same finalized block.
        assert_eq!(
            params[2][0],
            json!({
                "address": WALLET,
                "topics": [WALLET_INTENT_RAN_TOPIC0],
                "fromBlock": "0x74cc1c9",
                "toBlock": ANCHOR,
            })
        );
    }

    #[test]
    fn a_used_nonce_without_its_log_is_an_error() {
        let nonce = 1_794_749_910_791;
        let empty = json!({"result": []});
        let (url, _server) = mock_rpc(vec![
            finalized("0x1000", DEADLINE + 1),
            ("eth_call", word(u128::from(nonce) + 5)),
            ("eth_getLogs", empty.clone()),
            ("eth_getLogs", empty.clone()),
            ("eth_getLogs", empty),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let error = read_lost_intent(&rpc, WALLET, &header(nonce), Duration::ZERO).unwrap_err();

        assert!(error.to_string().contains("no intent log"), "{error}");
    }

    #[test]
    fn a_failed_read_is_an_error() {
        let (url, _server) = mock_rpc(vec![(
            "eth_getBlockByNumber",
            json!({"error": {"code": -32000, "message": "upstream unavailable"}}),
        )]);
        let rpc = JsonRpc::new(url, None).unwrap();

        assert!(read_lost_intent(&rpc, WALLET, &header(5), Duration::ZERO).is_err());
    }
}
