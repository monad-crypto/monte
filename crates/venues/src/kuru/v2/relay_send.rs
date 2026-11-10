//! KURU2 order entry through Kuru Relay: the trading EOA signs each call as a
//! wallet intent ([`super::intent`]) and Relay sends it with its own gas.
//!
//! One thread submits, one request at a time, in the order the strategy sent
//! them. Relay hands one wallet's transactions to a single sponsor lane in the
//! order it accepts them, so waiting for each answer keeps that order on
//! chain. That matters: intent nonces only increase, and a later intent that
//! lands first would make an earlier one revert. Each `BROADCAST` goes to the
//! shared receipt poller, which reads its logs exactly as it reads a direct
//! send's.
//!
//! As with a direct send, a refusal is fatal but does not stop the thread, so
//! graceful-shutdown cancels still go out.

use super::intent::{IntentHeader, WalletIntent};
use super::relay::{RelayClient, RelayError, Submitted, base_url, now_ms};
use super::*;
use crate::evm::abi::{encode_call, uint_word};
use crate::kuru2::views;

/// Unix seconds an intent stays valid after it is signed. A quote that has not
/// reached Relay in this long is stale anyway.
const DEFAULT_DEADLINE: Duration = Duration::from_secs(10);
/// How many times a refusal Relay calls retryable is retried, and the longest
/// wait honored between tries.
const MAX_RETRIES: usize = 3;
const MAX_RETRY_WAIT: Duration = Duration::from_secs(2);
/// How often an idle sender checks its token, so a renewal does not land on
/// the next order's path.
const IDLE_CHECK: Duration = Duration::from_secs(5);
/// EIP-7702 delegated code: this prefix, then the 20-byte delegate.
const DELEGATION_PREFIX: [u8; 3] = [0xef, 0x01, 0x00];

/// The trading EOA's Relay session and intent state for one KURU2 market.
pub(crate) struct Kuru2Relay {
    client: RelayClient,
    chain_id: u64,
    account_id: u64,
    market: [u8; 20],
    /// The account root's authorization epoch every intent binds. A signer
    /// grant or revocation advances it, after which intents revert with
    /// `StaleAuthorizationEpoch` until the venue restarts.
    auth_nonce: u128,
    /// The last intent nonce used; the next is greater.
    last_nonce: u64,
    deadline: Duration,
}

impl Kuru2Relay {
    /// Check the signer can trade through Relay, read its intent state, and
    /// log in. Read-only on chain.
    pub(crate) fn connect(
        tx_client: &KuruRpcTransactionClient,
        context: &Kuru2Context,
    ) -> Result<Self, KuruClientError> {
        let wallet = tx_client.address_hex();
        let code: String = tx_client
            .rpc
            .call("eth_getCode", json!([wallet, "latest"]))?;
        let code = decode_hex_data(&code)?;
        if code.len() != 23 || code[..3] != DELEGATION_PREFIX {
            return Err(KuruClientError::new(format!(
                "signer {wallet} is not an EIP-7702 delegated KuruTradingWallet, so Kuru Relay \
                 cannot trade for it; onboard it (docs.kuru.io/sdk/relay-onboarding) or set \
                 KURU2_ORDER_ENTRY=direct"
            )));
        }
        let read_word = |to: &str, data: Vec<u8>, field: &str| -> Result<u128, KuruClientError> {
            tx_client
                .rpc
                .eth_call(to, &data)?
                .get(..32)
                .and_then(word_to_u128)
                .ok_or_else(|| {
                    KuruClientError::new(format!("KURU2 {field} is missing or too large"))
                })
        };
        let last_nonce = read_word(
            &wallet,
            function_selector("lastSeenOrderNonce()").to_vec(),
            "lastSeenOrderNonce",
        )?;
        let account_core = tx_client
            .rpc
            .eth_call(
                &context.market_address,
                &encode_call(views::ACCOUNT_CORE, &[]),
            )?
            .get(12..32)
            .map(|address| format!("0x{}", hex::encode(address)))
            .ok_or_else(|| KuruClientError::new("KURU2 accountCore() returned no address"))?;
        let auth_nonce = read_word(
            &account_core,
            encode_call(
                "accountAuthorizationEpoch(uint40)",
                &[uint_word(u128::from(context.account_id))],
            ),
            "accountAuthorizationEpoch",
        )?;
        let url = base_url(env::var("KURU_RELAY_URL").ok(), tx_client.chain_id)
            .map_err(KuruClientError::new)?;
        let deadline = optional_env_u64("KURU_RELAY_DEADLINE_SECS")?
            .map_or(DEFAULT_DEADLINE, Duration::from_secs);
        let mut client = RelayClient::new(url, tx_client.signer.clone(), context.account_id)
            .map_err(relay_error)?;
        client.ensure_session().map_err(relay_error)?;
        Ok(Self {
            client,
            chain_id: tx_client.chain_id,
            account_id: context.account_id,
            market: parse_evm_address("market", &context.market_address)?,
            auth_nonce,
            last_nonce: u64::try_from(last_nonce).unwrap_or(u64::MAX),
            deadline,
        })
    }

    /// Strictly increasing, and as close to the clock as that allows: the
    /// wallet refuses a nonce too far ahead of block time.
    fn next_nonce(&mut self) -> u64 {
        self.last_nonce = now_ms().max(self.last_nonce + 1);
        self.last_nonce
    }

    /// Sign `intent` and submit it, retrying what Relay calls retryable. A
    /// retry resends the same signed intent: Relay refused it, so nothing went
    /// out under it.
    pub(crate) fn submit(
        &mut self,
        intent: &WalletIntent,
        client_order_id: [u8; 32],
    ) -> Result<Submitted, RelayError> {
        let header = IntentHeader {
            account_id: self.account_id,
            market: self.market,
            auth_nonce: self.auth_nonce,
            nonce: self.next_nonce(),
            deadline: (now_ms() / 1000) + self.deadline.as_secs(),
            client_order_id,
        };
        let payload = intent.signed_payload(self.client.signer(), self.chain_id, &header)?;
        let mut renewed = false;
        let mut retries = 0;
        loop {
            match self.client.submit(intent.relay_method(), &payload) {
                Ok(submitted) => return Ok(submitted),
                Err(error) => {
                    if let Some(submitted) = error.unknown_broadcast() {
                        eprintln!("{error}; polling candidate {}", submitted.tx_hash());
                        return Ok(submitted);
                    }
                    if error.is_authentication() && !renewed {
                        renewed = true;
                        self.client.drop_session();
                        continue;
                    }
                    let expired = now_ms() / 1000 >= header.deadline;
                    if !error.retryable || retries >= MAX_RETRIES || expired {
                        return Err(error);
                    }
                    retries += 1;
                    thread::sleep(
                        error
                            .retry_after
                            .unwrap_or(Duration::from_millis(100))
                            .min(MAX_RETRY_WAIT),
                    );
                }
            }
        }
    }

    fn keep_session(&mut self) {
        if let Err(error) = self.client.ensure_session() {
            eprintln!("KURU2 Relay login failed while idle: {error}");
        }
    }
}

fn relay_error(error: RelayError) -> KuruClientError {
    KuruClientError::new(error.to_string())
}

/// Start the submit thread, in place of the direct sender.
pub(in crate::kuru) fn spawn(
    mut relay: Kuru2Relay,
    command_rx: mpsc::Receiver<KuruAsyncSendCommand>,
    submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
    fatal_tx: mpsc::Sender<KuruClientError>,
) -> JoinHandle<()> {
    thread::Builder::new()
        .name("kuru2-relay-send".to_owned())
        .spawn(move || {
            loop {
                let request = match command_rx.recv_timeout(IDLE_CHECK) {
                    Ok(KuruAsyncSendCommand::Send(request)) => request,
                    Ok(KuruAsyncSendCommand::Shutdown) => return,
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        relay.keep_session();
                        continue;
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => return,
                };
                let Some((intent, client_order_id)) = &request.kuru2_intent else {
                    let _ = fatal_tx.send(KuruClientError::new(
                        "KURU2 Relay sender got a call it cannot sign as an intent",
                    ));
                    continue;
                };
                let rpc_submit_start_ts = now_timestamp_ns();
                let result = relay.submit(intent, *client_order_id);
                let action_timing = ActionLifecycleTimestamps {
                    rpc_submit_start_ts: Some(rpc_submit_start_ts),
                    rpc_submit_done_ts: Some(now_timestamp_ns()),
                    ..ActionLifecycleTimestamps::default()
                };
                match result {
                    // Relay pays the gas, so nothing is charged to the strategy.
                    Ok(submitted) => {
                        let tracked = submitted_tx.send(SubmittedKuruTransaction {
                            tx_hash: submitted.tx_hash().to_owned(),
                            pending: request.pending,
                            action_timing,
                            gas_limit: 0,
                        });
                        if tracked.is_err() {
                            let _ = fatal_tx.send(KuruClientError::new(
                                "Kuru receipt poll worker disconnected before transaction \
                                 could be tracked",
                            ));
                        }
                    }
                    Err(error) => {
                        let _ = fatal_tx.send(KuruClientError::new(format!(
                            "{error} (for {})",
                            request.request.internal_order_id
                        )));
                    }
                }
            }
        })
        .expect("failed to spawn KURU2 Relay send worker")
}

impl KuruRpcTransactionClient {
    /// Submit one startup intent through Relay and wait for its receipt.
    pub(super) fn relay_startup_call(
        &mut self,
        intent: &WalletIntent,
        client_order_id: [u8; 32],
        label: &str,
    ) -> Result<(), KuruClientError> {
        let relay = self
            .kuru2_relay
            .as_mut()
            .ok_or_else(|| KuruClientError::new("KURU2 Relay is not connected"))?;
        let tx_hash = relay
            .submit(intent, client_order_id)
            .map_err(relay_error)?
            .tx_hash()
            .to_owned();
        let receipts = self.receipt_client();
        let deadline = Instant::now() + STARTUP_RECEIPT_WAIT;
        loop {
            if let Some(receipt) = receipts.transaction_receipt(&tx_hash, now_timestamp_ns())? {
                return if receipt.success {
                    Ok(())
                } else {
                    Err(KuruClientError::new(format!("{label} {tx_hash} reverted")))
                };
            }
            if Instant::now() >= deadline {
                return Err(KuruClientError::new(format!(
                    "{label} {tx_hash} has no receipt after {STARTUP_RECEIPT_WAIT:?}"
                )));
            }
            thread::sleep(KURU_ASYNC_RECEIPT_POLL_INTERVAL);
        }
    }
}

#[cfg(test)]
impl Kuru2Relay {
    /// A session against `url` with known intent state, skipping the chain
    /// reads and the login `connect` does.
    pub(crate) fn for_test(url: String, auth_nonce: u128, last_nonce: u64) -> Self {
        Self {
            client: RelayClient::new(url, super::relay::tests::signer(), 7).unwrap(),
            chain_id: 143,
            account_id: 7,
            // The KURU2 tests' market.
            market: parse_evm_address("market", "0xc9de998e272d59a19cea3783c8dd44f87a86405d")
                .unwrap(),
            auth_nonce,
            last_nonce,
            deadline: DEFAULT_DEADLINE,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::relay::tests::{broadcast, login_script, mock_relay};
    use super::*;

    fn intent() -> WalletIntent {
        WalletIntent::Replace {
            ops: vec![[0x11; 32]],
        }
    }

    #[test]
    fn nonces_strictly_increase_from_the_wallet_last_seen() {
        let mut relay = Kuru2Relay::for_test("http://127.0.0.1:1".into(), 1, u64::MAX - 10);
        assert_eq!(relay.next_nonce(), u64::MAX - 9);
        let mut relay = Kuru2Relay::for_test("http://127.0.0.1:1".into(), 1, 0);
        let first = relay.next_nonce();
        assert!(first >= now_ms() - 1_000);
        assert!(relay.next_nonce() > first);
    }

    #[test]
    fn a_rate_limited_intent_is_resent_unchanged_under_a_new_request_id() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push((
            "/relay",
            429,
            json!({"requestId": null, "status": "REJECTED", "code": "RATE_LIMITED", "message": "slow", "retryable": true, "retryAfterMs": 10, "candidateTxHash": null}),
        ));
        script.push(broadcast("0xaa"));
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);

        let submitted = relay.submit(&intent(), [0xab; 32]).unwrap();

        assert_eq!(submitted.tx_hash(), "0xaa");
        let received = server.join().unwrap();
        let (first, second) = (&received[2].body, &received[3].body);
        assert_eq!(first["payload"], second["payload"]);
        assert_ne!(first["requestId"], second["requestId"]);
        let header = &first["payload"]["header"];
        assert_eq!(header["accountId"], "7");
        assert_eq!(header["authNonce"], "3");
        assert_eq!(header["clientOrderId"], format!("0x{}", "ab".repeat(32)));
        let nonce: u64 = header["nonce"].as_str().unwrap().parse().unwrap();
        let deadline: u64 = header["deadline"].as_str().unwrap().parse().unwrap();
        assert_eq!(deadline, nonce / 1000 + DEFAULT_DEADLINE.as_secs());
    }

    #[test]
    fn a_refused_token_logs_in_again_once() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        let refused = (
            "/relay",
            401,
            json!({"code": "AUTHENTICATION_FAILED", "message": "expired", "retryable": false}),
        );
        script.push(refused.clone());
        script.extend(login_script("2099-01-01T00:00:00Z"));
        script.push(refused);
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert!(error.is_authentication());
        assert_eq!(server.join().unwrap().len(), 6);
    }

    #[test]
    fn a_refusal_that_is_not_retryable_is_returned_at_once() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push((
            "/relay",
            400,
            json!({"requestId": null, "status": "REJECTED", "code": "INVALID_SIGNATURE", "message": "bad", "retryable": false, "retryAfterMs": null, "candidateTxHash": null}),
        ));
        let (url, server) = mock_relay(script);
        let mut relay = Kuru2Relay::for_test(url, 3, 0);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert_eq!(error.code, "INVALID_SIGNATURE");
        assert_eq!(error.http_status, Some(400));
        server.join().unwrap();
    }
}
