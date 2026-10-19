//! Kuru sends: one `eth_sendRawTransactionSync` call per action, which returns
//! the receipt once the transaction's block executes.
//!
//! The signer assigns nonces in order and signs, then gives each transaction its
//! own thread for the blocking call, so actions never queue behind each other.
//! Concurrency is capped at `MAX_IN_FLIGHT_SENDS`; refusing past that is fatal,
//! and so is failing to start a thread, but neither stops the signer.
//! A send that may be live but got no receipt is resent once and handed to the
//! receipt poller by its locally computed hash; the poller gives up on it after
//! `KURU_RECEIPT_POLL_TIMEOUT` and reports a fatal. Any other error, including a
//! nonce error, is fatal. The signer keeps running so graceful-shutdown cancels
//! can still be sent.
//!
//! A rejected send leaves its nonce unused while later sends are already live at
//! higher nonces, so the signer reuses that one nonce rather than refetching:
//! the node reports the unused nonce as next pending, and refetching would hand
//! out the live ones a second time. A nonce error means the chain disagrees with
//! the whole sequence, so that alone forces a refetch.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Mutex, Weak};
use std::time::Instant;

use super::*;

const SYNC_SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// EIP-7966 "no receipt before the node's timeout" (5 s on Monad): may still land.
const SYNC_SEND_TIMEOUT_CODE: i64 = 4;
const GAS_PRICE_REFRESH: Duration = Duration::from_secs(1);
/// How long to wait for in-flight sends to finish before refreshing the nonce.
/// A send that got no answer makes a second call to resend, so it ends within
/// two `SYNC_SEND_TIMEOUT`s; the slack covers thread scheduling.
const QUIESCE_TIMEOUT: Duration = SYNC_SEND_TIMEOUT
    .saturating_mul(2)
    .saturating_add(Duration::from_secs(2));
const QUIESCE_POLL: Duration = Duration::from_millis(5);
/// Ceiling on concurrent send threads. A hung endpoint holds each one for the
/// sync send plus the resend, so prod's 6 actions per 0.5 s tops out near 240;
/// this only trips when sends have stopped completing.
const MAX_IN_FLIGHT_SENDS: usize = 256;
/// A send thread does one HTTP POST and a JSON decode, so it needs far less
/// than the 2 MiB default.
const SEND_THREAD_STACK: usize = 256 * 1024;

pub(super) fn spawn(
    mut client: KuruRpcTransactionClient,
    params: KuruOrderBookParams,
    command_rx: mpsc::Receiver<KuruAsyncSendCommand>,
    submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
    event_tx: mpsc::Sender<TimedKuruOrderEvent>,
    action_timing_tx: mpsc::Sender<TimedActionLifecycle>,
    fatal_tx: mpsc::Sender<KuruClientError>,
) -> JoinHandle<()> {
    let sender = SyncSender {
        http: reqwest::blocking::Client::builder()
            .timeout(SYNC_SEND_TIMEOUT)
            .build()
            .expect("failed to build Kuru sync send HTTP client"),
        rpc_url: client.rpc_url.clone(),
        params,
        submitted_tx,
        event_tx,
        action_timing_tx,
        fatal_tx,
        nonce_stale: Arc::new(AtomicBool::new(false)),
        free_nonces: Arc::new(Mutex::new(BTreeSet::new())),
        in_flight: Arc::new(AtomicUsize::new(0)),
    };
    thread::Builder::new()
        .name("kuru-tx-sign".to_owned())
        .spawn(move || {
            // Ends on Shutdown or when the client is dropped.
            while let Ok(KuruAsyncSendCommand::Send(request)) = command_rx.recv() {
                let nonce = match sender.next_send_nonce(&mut client) {
                    Ok(nonce) => nonce,
                    Err(error) => {
                        let _ = sender.fatal_tx.send(error);
                        continue;
                    }
                };
                match client.sign_transaction(&request.request, nonce) {
                    Ok(signed) => {
                        // One thread per in-flight send; each ends within SYNC_SEND_TIMEOUT.
                        // Failing to start one must not kill the signer: it would take
                        // graceful-shutdown cancels down with every later send.
                        if let Err(error) = sender.spawn_send(signed, *request) {
                            sender.release_nonce(nonce);
                            let _ = sender.fatal_tx.send(error);
                        }
                    }
                    Err(error) => {
                        // Keep running so graceful-shutdown cancels can still be sent.
                        sender.release_nonce(nonce);
                        let _ = sender.fatal_tx.send(error);
                    }
                }
            }
        })
        .expect("failed to spawn Kuru tx sign worker")
}

#[derive(Clone)]
struct SyncSender {
    http: reqwest::blocking::Client,
    rpc_url: String,
    params: KuruOrderBookParams,
    submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
    event_tx: mpsc::Sender<TimedKuruOrderEvent>,
    action_timing_tx: mpsc::Sender<TimedActionLifecycle>,
    fatal_tx: mpsc::Sender<KuruClientError>,
    /// Set after a nonce error; the signer then re-fetches the nonce.
    nonce_stale: Arc<AtomicBool>,
    /// Nonces that were allocated but never reached the chain. Reused before any
    /// new nonce, so the gap they leave cannot strand live higher-nonce sends.
    free_nonces: Arc<Mutex<BTreeSet<u64>>>,
    /// Sends that have been signed but have not finished. The signer drains this
    /// before refreshing the nonce so a refresh cannot reissue a live nonce.
    in_flight: Arc<AtomicUsize>,
}

/// Decrements the in-flight count when a send thread ends, including on panic.
struct InFlightGuard(Arc<AtomicUsize>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl SyncSender {
    /// Reuse the lowest unused nonce, else continue the local sequence. A nonce
    /// error is the one case where the local sequence cannot be trusted at all.
    fn next_send_nonce(
        &self,
        client: &mut KuruRpcTransactionClient,
    ) -> Result<u64, KuruClientError> {
        if self.nonce_stale.swap(false, Ordering::Relaxed) {
            // A refetch must not race sends that have not reached the node yet.
            self.await_quiesced();
            // A refetched sequence supersedes anything held for reuse.
            self.clear_free_nonces();
            client.next_nonce = None;
        }
        if let Some(nonce) = self.take_free_nonce() {
            return Ok(nonce);
        }
        client.next_nonce()
    }

    fn clear_free_nonces(&self) {
        self.free_nonces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    fn take_free_nonce(&self) -> Option<u64> {
        self.free_nonces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_first()
    }

    fn release_nonce(&self, nonce: u64) {
        self.free_nonces
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(nonce);
    }

    /// Start a send on its own thread. Refuses once `MAX_IN_FLIGHT_SENDS` are
    /// outstanding: at that point sends are not completing, which the receipt
    /// deadline already treats as fatal. Queueing instead would reintroduce the
    /// head-of-line blocking that sending per thread exists to avoid.
    fn spawn_send(
        &self,
        signed: SignedKuruTransaction,
        request: PendingKuruTransactionRequest,
    ) -> Result<(), KuruClientError> {
        let client_order_id = request.request.client_order_id.clone();
        if self.in_flight.load(Ordering::SeqCst) >= MAX_IN_FLIGHT_SENDS {
            return Err(KuruClientError::new(format!(
                "{MAX_IN_FLIGHT_SENDS} Kuru sends already in flight; not sending {client_order_id}"
            )));
        }
        self.in_flight.fetch_add(1, Ordering::SeqCst);
        let sender = self.clone();
        thread::Builder::new()
            .name("kuru-tx-sync".to_owned())
            .stack_size(SEND_THREAD_STACK)
            .spawn(move || sender.send(signed, request))
            .map(|_| ())
            .map_err(|error| {
                // The count is raised before the spawn, so a leak here would make
                // every later nonce refetch wait out QUIESCE_TIMEOUT.
                self.in_flight.fetch_sub(1, Ordering::SeqCst);
                KuruClientError::new(format!(
                    "failed to spawn Kuru tx sync send for {client_order_id}: {error}"
                ))
            })
    }

    /// Block until no send is in flight. Bounded: a send that outlives
    /// `QUIESCE_TIMEOUT` has already broken the timeout the HTTP client enforces.
    fn await_quiesced(&self) {
        let deadline = Instant::now() + QUIESCE_TIMEOUT;
        while self.in_flight.load(Ordering::SeqCst) > 0 {
            if Instant::now() >= deadline {
                eprintln!(
                    "Kuru sends still in flight after {QUIESCE_TIMEOUT:?}; refreshing nonce anyway"
                );
                return;
            }
            thread::sleep(QUIESCE_POLL);
        }
    }

    fn send(self, signed: SignedKuruTransaction, request: PendingKuruTransactionRequest) {
        let _in_flight = InFlightGuard(self.in_flight.clone());
        let rpc_submit_start_ts = now_timestamp_ns();
        let result = post_json_rpc::<KuruRpcTransactionReceipt>(
            &self.http,
            &self.rpc_url,
            "eth_sendRawTransactionSync",
            json!([hex_data(&signed.raw)]),
        );
        // The call returns with the receipt, so submit-done is also receipt time.
        let rpc_submit_done_ts = now_timestamp_ns();
        let action_timing = ActionLifecycleTimestamps {
            rpc_submit_start_ts: Some(rpc_submit_start_ts),
            rpc_submit_done_ts: Some(rpc_submit_done_ts),
            ..ActionLifecycleTimestamps::default()
        };
        match result {
            Ok(Some(receipt)) => {
                for client_order_id in request.pending.client_order_ids() {
                    let _ = self
                        .action_timing_tx
                        .send(TimedActionLifecycle::new(client_order_id, action_timing));
                }
                let receipt =
                    receipt.into_kuru_receipt(rpc_submit_start_ts, rpc_submit_done_ts, None);
                let timing = ResponseLifecycleTimestamps {
                    receipt_observed_ts: Some(rpc_submit_done_ts),
                    ..ResponseLifecycleTimestamps::default()
                };
                let events = revert::annotate_reverted_events(
                    events_for_kuru_receipt(&request.pending, &receipt, &self.params),
                    &receipt,
                    &self.http,
                    &self.rpc_url,
                );
                for event in events {
                    let _ = self.event_tx.send(TimedKuruOrderEvent::new(event, timing));
                }
            }
            Ok(None) => self.poll(signed, request, action_timing, "no receipt".to_owned()),
            Err(error) if error.may_be_live || error.code == Some(SYNC_SEND_TIMEOUT_CODE) => {
                // A gateway error may mean the node never saw the transaction.
                // Resending the same bytes is harmless if it did ("already known").
                let resend = post_json_rpc::<String>(
                    &self.http,
                    &self.rpc_url,
                    "eth_sendRawTransaction",
                    json!([hex_data(&signed.raw)]),
                );
                // Not fatal on its own: the original send may still be live, and
                // the receipt poller decides. Worth seeing when an endpoint is down.
                if let Err(resend_error) = resend {
                    eprintln!(
                        "Kuru resend for {} failed: {}",
                        request.request.client_order_id, resend_error.message
                    );
                }
                self.poll(signed, request, action_timing, error.message);
            }
            Err(error) => {
                let error: KuruClientError = error.into();
                if is_nonce_error(&error) {
                    self.nonce_stale.store(true, Ordering::Relaxed);
                } else {
                    // The node rejected it, so this nonce never lands. Later sends
                    // are already live above it; reuse it instead of refetching.
                    self.release_nonce(signed.nonce);
                }
                let _ = self.fatal_tx.send(error);
            }
        }
    }

    fn poll(
        self,
        signed: SignedKuruTransaction,
        request: PendingKuruTransactionRequest,
        action_timing: ActionLifecycleTimestamps,
        reason: String,
    ) {
        eprintln!(
            "Kuru sync send for {} ({}) unconfirmed, polling receipt: {reason}",
            request.request.client_order_id, signed.tx_hash
        );
        if self
            .submitted_tx
            .send(SubmittedKuruTransaction {
                tx_hash: signed.tx_hash,
                pending: request.pending,
                action_timing,
            })
            .is_err()
        {
            let _ = self.fatal_tx.send(KuruClientError::new(
                "Kuru receipt poll worker disconnected before transaction could be tracked",
            ));
        }
    }
}

/// Fetch the gas price now and keep it fresh until the client is dropped.
pub(super) fn gas_price_cache(
    client: &KuruRpcTransactionClient,
) -> Result<Arc<AtomicU64>, KuruClientError> {
    let wei = Arc::new(AtomicU64::new(fetch_gas_price(
        &client.http,
        &client.rpc_url,
    )?));
    let (http, rpc_url, cache) = (
        client.http.clone(),
        client.rpc_url.clone(),
        Arc::downgrade(&wei),
    );
    thread::spawn(move || refresh_gas_price(&http, &rpc_url, cache));
    Ok(wei)
}

fn refresh_gas_price(http: &reqwest::blocking::Client, rpc_url: &str, cache: Weak<AtomicU64>) {
    loop {
        thread::sleep(GAS_PRICE_REFRESH);
        let Some(cache) = cache.upgrade() else {
            return;
        };
        match fetch_gas_price(http, rpc_url) {
            Ok(wei) => cache.store(wei, Ordering::Relaxed),
            Err(error) => eprintln!("Kuru gas price refresh failed; keeping last value: {error}"),
        }
    }
}

fn fetch_gas_price(
    http: &reqwest::blocking::Client,
    rpc_url: &str,
) -> Result<u64, KuruClientError> {
    let hex = post_json_rpc::<String>(http, rpc_url, "eth_gasPrice", json!([]))?
        .ok_or_else(|| KuruClientError::new("rpc eth_gasPrice returned no result"))?;
    u64::try_from(parse_hex_u128(&hex)?)
        .map_err(|_| KuruClientError::new(format!("gas price {hex} exceeds u64")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock_rpc::mock_rpc;
    use serde_json::Value;
    use std::time::Instant;

    const MARKET: &str = "0x00000000000000000000000000000000000000aa";

    fn transaction_client(url: &str) -> KuruRpcTransactionClient {
        let config = KuruRpcTransactionClientConfig::new(
            url,
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .with_chain_id(143)
        .with_fees(100, 2);
        KuruRpcTransactionClient::try_new(config).unwrap()
    }

    fn client(url: &str) -> KuruAsyncExecutionClient {
        let config = KuruRpcTransactionClientConfig::new(
            url,
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .with_chain_id(143)
        .with_fees(100, 2);
        let params = KuruOrderBookParams::new(1_000_000, 1_000_000, 6, 6);
        KuruAsyncExecutionClient::new(KuruRpcTransactionClient::try_new(config).unwrap(), params)
    }

    fn cancel(client: &mut KuruAsyncExecutionClient) {
        client
            .cancel_order(KuruCancelOrderRequest {
                timestamp: 1,
                client_order_id: ClientOrderId::from("c1"),
                venue_order_id: VenueOrderId::from("7"),
                instrument: InstrumentId::from("KURU.XAUT0USDC"),
                market_address: MARKET.to_owned(),
                side: Side::Buy,
                is_buy: true,
            })
            .unwrap();
    }

    fn receipt(status: &str) -> Value {
        json!({"result": {"transactionHash": "0x01", "status": status, "blockNumber": "0x10", "logs": []}})
    }

    fn wait_for_events(
        client: &mut KuruAsyncExecutionClient,
        count: usize,
    ) -> Vec<TimedKuruOrderEvent> {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut events = Vec::new();
        while events.len() < count {
            client.check_health().unwrap();
            events.extend(client.poll_events_with_timing());
            assert!(Instant::now() < deadline, "timed out waiting for events");
            thread::sleep(Duration::from_millis(5));
        }
        events
    }

    fn test_sender(
        submitted_tx: mpsc::Sender<SubmittedKuruTransaction>,
        fatal_tx: mpsc::Sender<KuruClientError>,
    ) -> SyncSender {
        SyncSender {
            http: reqwest::blocking::Client::new(),
            rpc_url: "http://127.0.0.1:1".to_owned(),
            params: KuruOrderBookParams::new(1_000_000, 1_000_000, 6, 6),
            submitted_tx,
            event_tx: mpsc::channel().0,
            action_timing_tx: mpsc::channel().0,
            fatal_tx,
            nonce_stale: Arc::new(AtomicBool::new(false)),
            free_nonces: Arc::new(Mutex::new(BTreeSet::new())),
            in_flight: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn pending_request() -> PendingKuruTransactionRequest {
        PendingKuruTransactionRequest {
            request: KuruTransactionRequest {
                timestamp: 1,
                client_order_id: ClientOrderId::from("c1"),
                action: KuruOnchainAction::Cancel,
                to: MARKET.to_owned(),
                data: Vec::new(),
                value: 0,
                gas_limit: None,
            },
            pending: PendingKuruTransaction::submit_limit(ClientOrderId::from("c1"), Side::Buy),
        }
    }

    /// 10, 11 and 12 go out in parallel and 10 is rejected. 11 and 12 are already
    /// live at the node, so the next send must fill the hole at 10 and the one
    /// after it must continue at 13 rather than colliding with the live 11.
    #[test]
    fn a_rejected_nonce_is_reused_and_live_nonces_are_not_reissued() {
        let (url, _server) = mock_rpc(vec![("eth_getTransactionCount", json!({"result": "0xa"}))]);
        let mut client = transaction_client(&url);
        let sender = test_sender(mpsc::channel().0, mpsc::channel().0);

        let issued: Vec<u64> = (0..3)
            .map(|_| sender.next_send_nonce(&mut client).unwrap())
            .collect();
        assert_eq!(issued, [10, 11, 12]);

        sender.release_nonce(10);

        assert_eq!(sender.next_send_nonce(&mut client).unwrap(), 10);
        assert_eq!(sender.next_send_nonce(&mut client).unwrap(), 13);
    }

    /// A nonce error means the chain disagrees with the sequence, so the local
    /// sequence and anything held for reuse are both discarded.
    #[test]
    fn a_nonce_error_refetches_and_drops_reusable_nonces() {
        let (url, _server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0xa"})),
            ("eth_getTransactionCount", json!({"result": "0x14"})),
        ]);
        let mut client = transaction_client(&url);
        let sender = test_sender(mpsc::channel().0, mpsc::channel().0);

        assert_eq!(sender.next_send_nonce(&mut client).unwrap(), 10);
        sender.release_nonce(10);
        sender.nonce_stale.store(true, Ordering::Relaxed);

        assert_eq!(sender.next_send_nonce(&mut client).unwrap(), 20);
    }

    fn signed(nonce: u64) -> SignedKuruTransaction {
        SignedKuruTransaction {
            raw: vec![1, 2, 3],
            tx_hash: format!("0x{nonce:02x}"),
            nonce,
        }
    }

    #[test]
    fn sends_are_refused_once_the_in_flight_ceiling_is_reached() {
        let sender = test_sender(mpsc::channel().0, mpsc::channel().0);
        sender
            .in_flight
            .store(MAX_IN_FLIGHT_SENDS, Ordering::SeqCst);

        let error = sender
            .spawn_send(signed(10), pending_request())
            .expect_err("should refuse past the ceiling");

        assert!(error.message().contains("already in flight"), "{error}");
        // Refusing must not consume a slot or start a thread.
        assert_eq!(sender.in_flight.load(Ordering::SeqCst), MAX_IN_FLIGHT_SENDS);
    }

    #[test]
    fn a_refused_send_frees_its_nonce_for_the_next_one() {
        let (url, _server) = mock_rpc(vec![("eth_getTransactionCount", json!({"result": "0xa"}))]);
        let mut client = transaction_client(&url);
        let sender = test_sender(mpsc::channel().0, mpsc::channel().0);
        sender
            .in_flight
            .store(MAX_IN_FLIGHT_SENDS, Ordering::SeqCst);

        let nonce = sender.next_send_nonce(&mut client).unwrap();
        assert_eq!(nonce, 10);
        assert!(sender.spawn_send(signed(nonce), pending_request()).is_err());
        // The signer hands a refused nonce back rather than leaving a gap.
        sender.release_nonce(nonce);

        sender.in_flight.store(0, Ordering::SeqCst);
        assert_eq!(sender.next_send_nonce(&mut client).unwrap(), 10);
    }

    #[test]
    fn nonce_refresh_waits_for_in_flight_sends() {
        let sender = test_sender(mpsc::channel().0, mpsc::channel().0);
        sender.in_flight.fetch_add(1, Ordering::SeqCst);
        let guard = InFlightGuard(sender.in_flight.clone());
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            drop(guard);
        });

        // Refreshing here would reissue the nonce the in-flight send already holds.
        let start = Instant::now();
        sender.await_quiesced();
        assert_eq!(sender.in_flight.load(Ordering::SeqCst), 0);
        assert!(start.elapsed() >= Duration::from_millis(50));
    }

    #[test]
    fn in_flight_guard_releases_on_panic() {
        let in_flight = Arc::new(AtomicUsize::new(1));
        let guard = InFlightGuard(in_flight.clone());
        let _ = thread::spawn(move || {
            let _guard = guard;
            panic!("send thread died");
        })
        .join();
        assert_eq!(in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn poll_reports_a_fatal_when_the_receipt_worker_is_gone() {
        let (submitted_tx, submitted_rx) = mpsc::channel();
        let (fatal_tx, fatal_rx) = mpsc::channel();
        let sender = test_sender(submitted_tx, fatal_tx);
        // A live transaction must not go untracked without anyone noticing.
        drop(submitted_rx);

        sender.poll(
            signed(10),
            pending_request(),
            ActionLifecycleTimestamps::default(),
            "no receipt".to_owned(),
        );

        assert!(
            fatal_rx
                .try_recv()
                .unwrap()
                .to_string()
                .contains("receipt poll worker disconnected")
        );
    }

    #[test]
    fn sync_send_is_one_rpc_call_per_action() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_sendRawTransactionSync", receipt("0x1")),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        let event = wait_for_events(&mut client, 1).remove(0);

        assert!(matches!(event.event, KuruOrderEvent::CancelAccepted { .. }));
        assert!(event.timing.receipt_observed_ts.is_some());
        assert_eq!(event.timing.chain_block_ts, None);
        assert_eq!(client.poll_action_lifecycle_timestamps().len(), 1);
        server.join().unwrap();
    }

    #[test]
    fn sync_send_timeout_polls_the_locally_computed_hash() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x0"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": SYNC_SEND_TIMEOUT_CODE, "message": "not included"}}),
            ),
            (
                "eth_sendRawTransaction",
                json!({"error": {"code": -32000, "message": "already known"}}),
            ),
            ("eth_getTransactionReceipt", receipt("0x0")),
            (
                "eth_getBlockByNumber",
                json!({"result": {"timestamp": "0x1"}}),
            ),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        let event = wait_for_events(&mut client, 1).remove(0);

        assert!(matches!(event.event, KuruOrderEvent::CancelRejected { .. }));
        let params = server.join().unwrap();
        assert_eq!(params[2], params[1], "resends the same signed bytes");
        let raw = decode_hex_data(params[1][0].as_str().unwrap()).unwrap();
        assert_eq!(params[3][0], hex_data(&Keccak256::digest(raw)));
    }

    fn wait_for_fatal(client: &mut KuruAsyncExecutionClient) -> KuruClientError {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if let Err(error) = client.check_health() {
                return error;
            }
            assert!(Instant::now() < deadline, "expected a fatal error");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn sync_send_rejection_is_fatal_but_later_cancels_still_send() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "insufficient funds"}}),
            ),
            ("eth_sendRawTransactionSync", receipt("0x1")),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        assert!(
            wait_for_fatal(&mut client)
                .message()
                .contains("insufficient funds")
        );
        // Shutdown cancels still send, on the nonce the rejected send left unused.
        cancel(&mut client);
        wait_for_events(&mut client, 1);

        let params = server.join().unwrap();
        assert_eq!(params[1], params[2], "reuses the unmined nonce");
    }

    /// Only a nonce error refetches. The sequence is worthless then, so the next
    /// send must not reuse the nonce the rejected one held.
    #[test]
    fn sync_send_nonce_error_refetches_before_the_next_send() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            (
                "eth_sendRawTransactionSync",
                json!({"error": {"code": -32000, "message": "nonce too low"}}),
            ),
            (
                "eth_getTransactionCount",
                json!({"error": {"code": -32005, "message": "rate limited"}}),
            ),
            ("eth_getTransactionCount", json!({"result": "0x9"})),
            ("eth_sendRawTransactionSync", receipt("0x1")),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        assert!(
            wait_for_fatal(&mut client)
                .message()
                .contains("nonce too low")
        );
        // The re-fetch fails, then the next one sends.
        cancel(&mut client);
        assert!(
            wait_for_fatal(&mut client)
                .message()
                .contains("rate limited")
        );
        cancel(&mut client);
        wait_for_events(&mut client, 1);

        let params = server.join().unwrap();
        assert_ne!(
            params[1], params[4],
            "refetched nonce, not the rejected one"
        );
    }

    fn log(signature: &str, words: &[u128]) -> Value {
        let mut data = Vec::new();
        for word in words {
            push_word_u128(&mut data, *word);
        }
        json!({"address": MARKET, "topics": [event_topic_hex(signature)], "data": hex_data(&data)})
    }

    #[test]
    fn batch_update_is_one_transaction_with_an_event_per_order() {
        let logs = json!([
            log(
                "OrderCreated(uint40,address,uint96,uint32,bool)",
                &[42, 0, 1, 1, 1]
            ),
            log("OrdersCanceled(uint40[],address)", &[64, 0, 1, 7]),
        ]);
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x0"})),
            (
                "eth_sendRawTransactionSync",
                json!({"result": {"transactionHash": "0x01", "status": "0x1", "blockNumber": "0x10", "logs": logs}}),
            ),
        ]);
        let mut client = client(&url);
        let old = KuruCancelOrderRequest {
            timestamp: 1,
            client_order_id: ClientOrderId::from("old"),
            venue_order_id: VenueOrderId::from("7"),
            instrument: InstrumentId::from("KURU.XAUT0USDC"),
            market_address: MARKET.to_owned(),
            side: Side::Buy,
            is_buy: true,
        };
        let new = KuruLimitOrderRequest {
            timestamp: 1,
            client_order_id: ClientOrderId::from("new"),
            instrument: InstrumentId::from("KURU.XAUT0USDC"),
            market_address: MARKET.to_owned(),
            side: Side::Buy,
            is_buy: true,
            price: 99.5,
            size: 10.0,
            post_only: true,
        };

        client.batch_update(vec![old], vec![new]).unwrap();
        let events: Vec<KuruOrderEvent> = wait_for_events(&mut client, 2)
            .into_iter()
            .map(|timed| timed.event)
            .collect();

        assert!(events.iter().any(|event| matches!(
            event,
            KuruOrderEvent::CancelAccepted { client_order_id, .. } if client_order_id.as_str() == "old"
        )));
        assert!(events.iter().any(|event| matches!(
            event,
            KuruOrderEvent::Accepted { client_order_id, venue_order_id, .. }
                if client_order_id.as_str() == "new" && venue_order_id.as_str() == "42"
        )));
        assert_eq!(client.poll_action_lifecycle_timestamps().len(), 2);
        server.join().unwrap();
    }

    #[test]
    fn sync_send_prices_from_the_cached_gas_price() {
        let (url, server) = mock_rpc(vec![("eth_gasPrice", json!({"result": "0x64"}))]);
        let config = KuruRpcTransactionClientConfig::new(
            url,
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .with_chain_id(143);
        let client = KuruRpcTransactionClient::try_new(config).unwrap();
        server.join().unwrap();

        // The server is gone, so any further RPC would fail.
        assert_eq!(client.fees().unwrap(), (100, 100));
        assert_eq!(client.fees().unwrap(), (100, 100));
    }
}
