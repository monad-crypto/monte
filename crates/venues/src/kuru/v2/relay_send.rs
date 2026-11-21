//! KURU2 order entry through Kuru Relay: a trading key signs each call as a
//! wallet intent ([`super::intent`]) and Relay sends it with its own gas.
//!
//! Each trading key keeps at most one intent in flight. A key's intent nonces
//! must land in order (the wallet refuses any at or below the last it ran),
//! and Relay spreads one wallet's transactions over many sponsors, so it does
//! not keep their order. A key's worker therefore waits until the receipt
//! poller has settled its transaction before it takes the next call. With
//! several keys on the account, several calls are in flight at once, one per
//! key, taken from one queue in the order the strategy sent them. Why that
//! is safe across keys is in `docs/architecture/kuru-relay.md`.
//!
//! As with a direct send, a refusal is fatal but does not stop the worker,
//! so graceful-shutdown cancels still go out. A send whose reply was lost
//! (a timeout, a dropped connection) may still have been broadcast: the
//! worker waits out its intent's deadline and reads from the chain whether it
//! ran ([`super::lost_intent`]). Only if that fails is it fatal, and the
//! shutdown sweep ([`super::shutdown`]) cancels whatever it left resting.

use super::intent::{IntentHeader, WalletIntent};
use super::lost_intent::{LostIntent, resolve_lost_intent};
use super::receipt::relayed_intent_failure;
use super::relay::{RelayClient, RelayError, Submitted, base_url, now_ms};
use super::shutdown::{SIGNING_CLOSED, SigningGate};
use super::wallet::{AccountCoreReader, Delegation, Deployment};
use super::*;
use crate::evm::abi::encode_call;
use crate::evm::signer::EvmLocalSigner;
use crate::kuru2::views;
use std::sync::Mutex;

/// Unix seconds an intent stays valid after it is signed. A quote that has not
/// reached Relay in this long is stale anyway.
const DEFAULT_DEADLINE: Duration = Duration::from_secs(10);
/// How many times a refusal Relay calls retryable, or a connect failure, is
/// retried, and the longest wait honored between tries.
const MAX_RETRIES: usize = 3;
const MAX_RETRY_WAIT: Duration = Duration::from_secs(2);
/// How often an idle sender checks its token, so a renewal does not land on
/// the next order's path.
const IDLE_CHECK: Duration = Duration::from_secs(5);
/// Per chain read when settling a lost reply. Its key sends nothing until the
/// reads finish, so a hung node must fail fast rather than at reqwest's 30 s.
const LOST_INTENT_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// The trading EOA's Relay session and intent state for one KURU2 market.
#[derive(Clone)]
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
    /// Admits each intent before it is signed; closed for the shutdown sweep.
    gate: SigningGate,
    /// For reading what became of an intent whose Relay reply was lost.
    rpc: JsonRpc,
    /// The header of the intent the last [`Self::submit`] signed, if any.
    signed: Option<IntentHeader>,
}

impl Kuru2Relay {
    /// Check `signer` can trade the account through Relay, read its intent
    /// state, and log in. Read-only on chain.
    pub(crate) fn connect(
        tx_client: &KuruRpcTransactionClient,
        context: &Kuru2Context,
        signer: EvmLocalSigner,
    ) -> Result<Self, KuruClientError> {
        let wallet = signer.address_hex();
        let expected = Deployment::for_chain(tx_client.chain_id)?.trading_wallet;
        if let Some(problem) = Delegation::read(&tx_client.rpc, &wallet)?.problem(&wallet, expected)
        {
            return Err(KuruClientError::new(format!(
                "{problem}, or set venue.order_entry to direct"
            )));
        }
        let account_core = tx_client
            .rpc
            .eth_call(
                &context.market_address,
                &encode_call(views::ACCOUNT_CORE, &[]),
            )?
            .get(12..32)
            .map(|address| format!("0x{}", hex::encode(address)))
            .ok_or_else(|| KuruClientError::new("KURU2 accountCore() returned no address"))?;
        let core = AccountCoreReader {
            rpc: &tx_client.rpc,
            account_core,
        };
        if !core.can_trade(context.account_id, &signer.address())? {
            return Err(KuruClientError::new(format!(
                "trading key {wallet} may not trade KURU2 account {}; grant it TRADE with \
                 kuru2_onboard",
                context.account_id
            )));
        }
        let auth_nonce = core.authorization_epoch(context.account_id)?;
        let last_nonce = tx_client
            .rpc
            .eth_call(&wallet, &function_selector("lastSeenOrderNonce()"))?
            .get(..32)
            .and_then(word_to_u128)
            .ok_or_else(|| KuruClientError::new("KURU2 lastSeenOrderNonce is missing"))?;
        let url = base_url(env::var("KURU_RELAY_URL").ok(), tx_client.chain_id)
            .map_err(KuruClientError::new)?;
        let deadline = optional_env_u64("KURU_RELAY_DEADLINE_SECS")?
            .map_or(DEFAULT_DEADLINE, Duration::from_secs);
        let mut client =
            RelayClient::new(url, signer, Some(context.account_id)).map_err(relay_error)?;
        client.ensure_session().map_err(relay_error)?;
        Ok(Self {
            client,
            chain_id: tx_client.chain_id,
            account_id: context.account_id,
            market: parse_evm_address("market", &context.market_address)?,
            auth_nonce,
            last_nonce: u64::try_from(last_nonce).unwrap_or(u64::MAX),
            deadline,
            gate: SigningGate::default(),
            rpc: JsonRpc::new(tx_client.rpc.url(), Some(LOST_INTENT_READ_TIMEOUT))?,
            signed: None,
        })
    }

    /// Sign only what `gate` admits, so every key a run uses stops together.
    pub(super) fn use_gate(&mut self, gate: SigningGate) {
        self.gate = gate;
    }

    /// This key's session for the shutdown sweep, on a gate of its own, with
    /// nonces after `after_nonce`, the last the send workers signed.
    pub(super) fn for_sweep(&self, after_nonce: u64) -> Self {
        let mut relay = self.clone();
        relay.gate = SigningGate::default();
        relay.last_nonce = relay.last_nonce.max(after_nonce);
        relay
    }

    pub(crate) fn wallet(&self) -> String {
        self.client.signer().address_hex()
    }

    /// Strictly increasing, and as close to the clock as that allows: the
    /// wallet refuses a nonce too far ahead of block time.
    fn next_nonce(&mut self) -> u64 {
        self.last_nonce = now_ms().max(self.last_nonce + 1);
        self.last_nonce
    }

    /// Sign `intent` and submit it, retrying what Relay calls retryable and a
    /// connection that was never set up (`CONNECT`). A retry resends the same
    /// signed intent: Relay refused it or never saw it, so nothing went out
    /// under it. Any failure after the request may have reached Relay is
    /// returned, since a resend could broadcast it twice.
    pub(crate) fn submit(
        &mut self,
        intent: &WalletIntent,
        client_order_id: [u8; 32],
    ) -> Result<Submitted, RelayError> {
        self.signed = None;
        let header = IntentHeader {
            account_id: self.account_id,
            market: self.market,
            auth_nonce: self.auth_nonce,
            nonce: self.next_nonce(),
            deadline: (now_ms() / 1000) + self.deadline.as_secs(),
            client_order_id,
        };
        if !self.gate.admit(header.nonce, header.deadline) {
            return Err(RelayError {
                code: SIGNING_CLOSED.to_owned(),
                message: "the shutdown sweep has stopped signing".to_owned(),
                http_status: None,
                retryable: false,
                retry_after: None,
                candidate_tx_hash: None,
            });
        }
        let payload = intent.signed_payload(self.client.signer(), self.chain_id, &header)?;
        self.signed = Some(header.clone());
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
                    eprintln!("{error}; resending ({retries}/{MAX_RETRIES})");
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

/// The reason the orders of an intent that never ran are rejected with.
const NEVER_RAN_REASON: &str = "Relay reply lost; the intent expired without running";

/// What a call sent through Relay came to.
#[derive(Debug, PartialEq, Eq)]
enum Sent {
    /// A transaction carrying it, whose receipt answers it.
    Transaction(String),
    /// Its intent never ran, and is past its deadline.
    NeverRan,
}

impl Kuru2Relay {
    /// After a failed [`Self::submit`]: a send whose reply was lost
    /// ([`RelayError::reply_lost`]) once its intent was signed may have been
    /// broadcast, so wait out the intent's deadline and read from the chain
    /// whether it ran. Any other failure, or a read that cannot tell, is a
    /// fatal.
    fn resolve_failed_send(
        &mut self,
        error: &RelayError,
        internal_order_id: &InternalOrderId,
    ) -> Result<Sent, KuruClientError> {
        let fatal = |detail: String| {
            KuruClientError::new(format!("{error} (for {internal_order_id}){detail}"))
        };
        let header = match self.signed.take() {
            Some(header) if error.reply_lost() => header,
            _ => return Err(fatal(String::new())),
        };
        eprintln!(
            "{error} (for {internal_order_id}); reading the chain for intent nonce {} once it \
             expires",
            header.nonce
        );
        match resolve_lost_intent(&self.rpc, &self.wallet(), &header) {
            Ok(LostIntent::Ran { tx_hash }) => {
                eprintln!(
                    "KURU2 Relay: intent nonce {} ran in {tx_hash}",
                    header.nonce
                );
                Ok(Sent::Transaction(tx_hash))
            }
            Ok(LostIntent::NeverRan) => {
                eprintln!("KURU2 Relay: intent nonce {} never ran", header.nonce);
                Ok(Sent::NeverRan)
            }
            Err(read) => Err(fatal(format!("; could not tell whether it ran: {read}"))),
        }
    }
}

/// Start one worker per trading key, in place of the direct sender. They
/// share one queue, so calls go out in the order the strategy sent them.
pub(in crate::kuru) fn spawn(
    relays: Vec<Kuru2Relay>,
    command_rx: mpsc::Receiver<KuruAsyncSendCommand>,
    submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
    fatal_tx: mpsc::Sender<KuruClientError>,
) -> JoinHandle<()> {
    let queue = Arc::new(Mutex::new(command_rx));
    let mut workers: Vec<JoinHandle<()>> = relays
        .into_iter()
        .enumerate()
        .map(|(index, relay)| {
            let (queue, submitted_tx, fatal_tx) =
                (queue.clone(), submitted_tx.clone(), fatal_tx.clone());
            thread::Builder::new()
                .name(format!("kuru2-relay-{index}"))
                .spawn(move || run_worker(relay, &queue, &submitted_tx, &fatal_tx))
                .expect("failed to spawn KURU2 Relay send worker")
        })
        .collect();
    // The client holds one handle; it outlives the workers it stands for.
    thread::Builder::new()
        .name("kuru2-relay-pool".to_owned())
        .spawn(move || {
            for worker in workers.drain(..) {
                let _ = worker.join();
            }
        })
        .expect("failed to spawn KURU2 Relay pool")
}

fn run_worker(
    mut relay: Kuru2Relay,
    queue: &Mutex<mpsc::Receiver<KuruAsyncSendCommand>>,
    submitted_tx: &mpsc::Sender<SubmittedKuruTransaction>,
    fatal_tx: &mpsc::Sender<KuruClientError>,
) {
    loop {
        // Held only while idle: a worker waiting on its receipt lets the
        // others take calls.
        let next = queue
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .recv_timeout(IDLE_CHECK);
        let request = match next {
            Ok(KuruAsyncSendCommand::Send(request)) => request,
            Ok(KuruAsyncSendCommand::Shutdown) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                return;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                relay.keep_session();
                continue;
            }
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
        let internal_order_id = &request.request.internal_order_id;
        let sent = match result {
            Ok(submitted) => Sent::Transaction(submitted.tx_hash().to_owned()),
            // Shutting down: the call was never signed, so nothing went out.
            Err(error) if error.code == SIGNING_CLOSED => {
                eprintln!(
                    "KURU2 Relay: not sending {internal_order_id} after the shutdown sweep began"
                );
                continue;
            }
            Err(error) => match relay.resolve_failed_send(&error, internal_order_id) {
                Ok(sent) => sent,
                Err(fatal) => {
                    let _ = fatal_tx.send(fatal);
                    continue;
                }
            },
        };
        let (tx_hash, never_ran) = match sent {
            Sent::Transaction(tx_hash) => (tx_hash, None),
            Sent::NeverRan => (String::new(), Some(NEVER_RAN_REASON.to_owned())),
        };
        let (settled_tx, settled_rx) = mpsc::channel();
        // Relay pays the gas, so nothing is charged to the strategy.
        let tracked = submitted_tx.send(SubmittedKuruTransaction {
            tx_hash,
            pending: request.pending,
            action_timing,
            gas_limit: 0,
            settled: SettleSignal(Some(settled_tx)),
            never_ran,
        });
        if tracked.is_err() {
            let _ = fatal_tx.send(KuruClientError::new(
                "Kuru receipt poll worker disconnected before transaction could be tracked",
            ));
            continue;
        }
        // One in flight per key: wait until the poller has its receipt or
        // has given up on it (and reported a fatal).
        let _ = settled_rx.recv();
    }
}

impl KuruRpcTransactionClient {
    /// Submit one startup or shutdown intent through Relay and wait for its
    /// receipt. An intent Relay's wrapper caught is an error, with its reason.
    pub(super) fn relay_startup_call(
        &mut self,
        intent: &WalletIntent,
        client_order_id: [u8; 32],
        label: &str,
    ) -> Result<(), KuruClientError> {
        let relay = self
            .kuru2_relays
            .first_mut()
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
                if !receipt.success {
                    return Err(KuruClientError::new(format!("{label} {tx_hash} reverted")));
                }
                // Relay's wrapper catches a failed intent inside a successful
                // transaction; name the failure rather than read on.
                return match relayed_intent_failure(&receipt) {
                    Some(reason) => {
                        Err(KuruClientError::new(format!("{label} {tx_hash}: {reason}")))
                    }
                    None => Ok(()),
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
        Self::for_test_key(url, 1, auth_nonce, last_nonce, false)
    }

    /// [`Self::for_test`] signing with private key `key`, optionally already
    /// logged in.
    pub(crate) fn for_test_key(
        url: String,
        key: u8,
        auth_nonce: u128,
        last_nonce: u64,
        logged_in: bool,
    ) -> Self {
        let signer = EvmLocalSigner::from_private_key_hex(&format!("{key:064x}")).unwrap();
        let rpc = JsonRpc::new(url.clone(), None).unwrap();
        let mut client = RelayClient::new(url, signer, Some(7)).unwrap();
        if logged_in {
            client = client.with_test_session();
        }
        Self {
            client,
            chain_id: 143,
            account_id: 7,
            // The KURU2 tests' market.
            market: parse_evm_address("market", "0xc9de998e272d59a19cea3783c8dd44f87a86405d")
                .unwrap(),
            auth_nonce,
            last_nonce,
            deadline: DEFAULT_DEADLINE,
            gate: SigningGate::default(),
            rpc,
            signed: None,
        }
    }
}

#[cfg(test)]
impl Kuru2Relay {
    /// Intents valid for `deadline` rather than the default.
    pub(crate) fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    /// Chain reads go to `url` rather than the Relay's.
    pub(crate) fn with_rpc(mut self, url: String) -> Self {
        self.rpc = JsonRpc::new(url, None).unwrap();
        self
    }
}

#[cfg(test)]
mod tests {
    use super::super::relay::tests::{
        UNBOUND_URL, broadcast, dropping_relay, login_script, mock_relay,
    };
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
        // Relay answered, so nothing went out: fatal at once, no chain reads.
        let started = Instant::now();
        let fatal = relay
            .resolve_failed_send(&error, &InternalOrderId::from("order"))
            .unwrap_err();
        assert_eq!(fatal.to_string(), format!("{error} (for order)"));
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn a_connect_failure_is_resent_until_the_retries_run_out() {
        let mut relay = Kuru2Relay::for_test_key(UNBOUND_URL.to_owned(), 1, 3, 0, true);
        let started = Instant::now();

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert_eq!(error.code, "CONNECT");
        // MAX_RETRIES resends, 100 ms apart.
        assert!(started.elapsed() >= Duration::from_millis(100) * MAX_RETRIES as u32);
    }

    #[test]
    fn a_connection_closed_after_the_request_is_not_resent() {
        let (url, server) = dropping_relay();
        let mut relay = Kuru2Relay::for_test_key(url, 1, 3, 0, true);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert_eq!(error.code, "TRANSPORT");
        assert_eq!(server.join().unwrap(), 1);
    }

    #[test]
    fn a_non_json_bad_gateway_is_not_resent() {
        let (url, server) = mock_relay(vec![("/relay", 502, json!("<html>bad gateway</html>"))]);
        let mut relay = Kuru2Relay::for_test_key(url, 1, 3, 0, true);

        let error = relay.submit(&intent(), [0xab; 32]).unwrap_err();

        assert_eq!(error.code, "HTTP_ERROR");
        assert_eq!(error.http_status, Some(502));
        assert!(!error.retryable);
        assert_eq!(error.message, "<html>bad gateway</html>");
        assert_eq!(server.join().unwrap().len(), 1);
    }
}
