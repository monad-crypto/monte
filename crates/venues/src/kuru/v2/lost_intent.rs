//! A KURU2 intent whose Relay reply was lost, resolved from the chain.
//!
//! A send that fails after the request may have reached Relay (a timeout, a
//! reset once connected) is ambiguous: Relay may have broadcast the intent.
//! Resending could land it twice, since Relay does not deduplicate. Instead
//! the worker waits until the intent's deadline has passed, after which it can
//! no longer land, and reads what happened:
//!
//! - The trading wallet's `lastSeenOrderNonce` is below the intent's nonce:
//!   it never ran, and never will. A wallet intent that ran and failed is
//!   rolled back with its nonce, so it reads the same way, and correctly: it
//!   changed nothing on the book.
//! - Otherwise the wallet ran it, and logged it: the transaction is the one
//!   whose wallet log carries the intent's nonce and `clientOrderId`. Its
//!   receipt then reads like any other.
//!
//! Anything else (a nonce used with no such log, a failed read) stays the
//! fatal it was, and the shutdown sweep cleans up.

use super::intent::IntentHeader;
use super::shutdown::BLOCK_TIME_MARGIN;
use super::*;
use crate::evm::abi::function_selector;
use serde_json::Value;

/// Topic of the log the trading wallet emits for each intent it runs, with
/// `(market, clientOrderId, nonce)` as data. Read from mainnet receipts
/// (e.g. `0x8a276bc9…` from wallet `0xa25a1d29…`); the event is not in the
/// ABI this crate carries.
const WALLET_INTENT_RAN_TOPIC0: &str =
    "0xb297136c1c3bba76101123d6e6d6fcb9e67b1a074c9d04a9e8079c12d0d715b1";

/// Blocks per `eth_getLogs` call, and how many calls back from the latest
/// block to look. At Monad's block time that covers well over a minute; the
/// intent was signed about `deadline + margin` (about 12s) earlier.
const LOG_WINDOW_BLOCKS: u64 = 100;
const LOG_WINDOWS: u64 = 3;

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
    let quiet_at = UNIX_EPOCH + Duration::from_secs(header.deadline) + BLOCK_TIME_MARGIN;
    if let Ok(wait) = quiet_at.duration_since(SystemTime::now()) {
        thread::sleep(wait);
    }
    read_lost_intent(rpc, wallet, header)
}

/// [`resolve_lost_intent`] once the deadline has passed.
fn read_lost_intent(
    rpc: &JsonRpc,
    wallet: &str,
    header: &IntentHeader,
) -> Result<LostIntent, KuruClientError> {
    let last_seen = rpc
        .eth_call(wallet, &function_selector("lastSeenOrderNonce()"))?
        .get(..32)
        .and_then(word_to_u128)
        .ok_or_else(|| KuruClientError::new("KURU2 lastSeenOrderNonce is missing"))?;
    if last_seen < u128::from(header.nonce) {
        return Ok(LostIntent::NeverRan);
    }
    let latest = rpc.hex_u64("eth_blockNumber", json!([]))?;
    for window in 0..LOG_WINDOWS {
        let to_block = latest.saturating_sub(window * LOG_WINDOW_BLOCKS);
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
         found in the last {} blocks",
        header.nonce,
        LOG_WINDOWS * LOG_WINDOW_BLOCKS
    )))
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

    fn header(nonce: u64) -> IntentHeader {
        IntentHeader {
            account_id: 54,
            market: [0x81; 20],
            auth_nonce: 0,
            nonce,
            deadline: 1_794_749_920,
            client_order_id: [0x7e; 32],
        }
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
        let (url, server) = mock_rpc(vec![("eth_call", word(1_794_749_910_790))]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let lost = read_lost_intent(&rpc, WALLET, &header(1_794_749_910_791)).unwrap();

        assert_eq!(lost, LostIntent::NeverRan);
        let params = server.join().unwrap();
        assert_eq!(params[0][0]["to"], WALLET);
    }

    #[test]
    fn an_intent_the_wallet_ran_is_found_by_its_log() {
        let nonce = 1_794_749_910_791;
        let (url, server) = mock_rpc(vec![
            ("eth_call", word(u128::from(nonce))),
            ("eth_blockNumber", json!({"result": "0x74cc22c"})),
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

        let lost = read_lost_intent(&rpc, WALLET, &header(nonce)).unwrap();

        assert_eq!(
            lost,
            LostIntent::Ran {
                tx_hash: "0x8a276bc9".to_owned()
            }
        );
        let params = server.join().unwrap();
        assert_eq!(
            params[2][0],
            json!({
                "address": WALLET,
                "topics": [WALLET_INTENT_RAN_TOPIC0],
                "fromBlock": "0x74cc1c9",
                "toBlock": "0x74cc22c",
            })
        );
    }

    #[test]
    fn a_used_nonce_without_its_log_is_an_error() {
        let nonce = 1_794_749_910_791;
        let empty = json!({"result": []});
        let (url, _server) = mock_rpc(vec![
            ("eth_call", word(u128::from(nonce) + 5)),
            ("eth_blockNumber", json!({"result": "0x1000"})),
            ("eth_getLogs", empty.clone()),
            ("eth_getLogs", empty.clone()),
            ("eth_getLogs", empty),
        ]);
        let rpc = JsonRpc::new(url, None).unwrap();

        let error = read_lost_intent(&rpc, WALLET, &header(nonce)).unwrap_err();

        assert!(error.to_string().contains("no intent log"), "{error}");
    }

    #[test]
    fn a_failed_read_is_an_error() {
        let (url, _server) = mock_rpc(vec![(
            "eth_call",
            json!({"error": {"code": -32000, "message": "upstream unavailable"}}),
        )]);
        let rpc = JsonRpc::new(url, None).unwrap();

        assert!(read_lost_intent(&rpc, WALLET, &header(5)).is_err());
    }
}
