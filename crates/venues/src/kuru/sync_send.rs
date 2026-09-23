//! Kuru sends: one `eth_sendRawTransactionSync` call per action, which returns
//! the receipt once the transaction's block executes.
//!
//! The signer assigns nonces in order and signs, then gives each transaction its
//! own thread for the blocking call, so actions never queue behind each other.
//! A send that may be live but got no receipt is resent once and handed to the
//! receipt poller by its locally computed hash. Any other error, including a
//! nonce error, is fatal. The signer keeps running and re-fetches the nonce, so
//! graceful-shutdown cancels can still be sent.

use std::sync::Weak;
use std::sync::atomic::AtomicBool;

use super::*;

const SYNC_SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// EIP-7966 "no receipt before the node's timeout" (5 s on Monad): may still land.
const SYNC_SEND_TIMEOUT_CODE: i64 = 4;
const GAS_PRICE_REFRESH: Duration = Duration::from_secs(1);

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
    };
    thread::Builder::new()
        .name("kuru-tx-sign".to_owned())
        .spawn(move || {
            // Ends on Shutdown or when the client is dropped.
            while let Ok(KuruAsyncSendCommand::Send(request)) = command_rx.recv() {
                if sender.nonce_stale.swap(false, Ordering::Relaxed) {
                    client.next_nonce = None;
                }
                match client.sign_transaction(&request.request) {
                    Ok(signed) => {
                        // One thread per in-flight send; each ends within SYNC_SEND_TIMEOUT.
                        let sender = sender.clone();
                        thread::Builder::new()
                            .name("kuru-tx-sync".to_owned())
                            .spawn(move || sender.send(signed, request))
                            .expect("failed to spawn Kuru tx sync send");
                    }
                    Err(error) => {
                        // Keep running so graceful-shutdown cancels can still be sent.
                        let _ = sender.fatal_tx.send(error);
                        client.next_nonce = None;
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
    /// Set after a rejected send; the signer then re-fetches the nonce.
    nonce_stale: Arc<AtomicBool>,
}

impl SyncSender {
    fn send(self, signed: SignedKuruTransaction, request: PendingKuruTransactionRequest) {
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
                let _ = self.action_timing_tx.send(TimedActionLifecycle::new(
                    request.pending.client_order_id.clone(),
                    action_timing,
                ));
                let receipt =
                    receipt.into_kuru_receipt(rpc_submit_start_ts, rpc_submit_done_ts, None);
                let timing = ResponseLifecycleTimestamps {
                    receipt_observed_ts: Some(rpc_submit_done_ts),
                    ..ResponseLifecycleTimestamps::default()
                };
                for event in events_for_kuru_receipt(&request.pending, &receipt, &self.params) {
                    let _ = self.event_tx.send(TimedKuruOrderEvent::new(event, timing));
                }
            }
            Ok(None) => self.poll(signed, request, action_timing, "no receipt".to_owned()),
            Err(error) if error.may_be_live || error.code == Some(SYNC_SEND_TIMEOUT_CODE) => {
                // A gateway error may mean the node never saw the transaction.
                // Resending the same bytes is harmless if it did ("already known").
                let _ = post_json_rpc::<String>(
                    &self.http,
                    &self.rpc_url,
                    "eth_sendRawTransaction",
                    json!([hex_data(&signed.raw)]),
                );
                self.poll(signed, request, action_timing, error.message);
            }
            Err(error) => {
                self.nonce_stale.store(true, Ordering::Relaxed);
                let _ = self.fatal_tx.send(error.into());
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
        let _ = self.submitted_tx.send(SubmittedKuruTransaction {
            tx_hash: signed.tx_hash,
            pending: request.pending,
            action_timing,
        });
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

    fn wait_for_event(client: &mut KuruAsyncExecutionClient) -> TimedKuruOrderEvent {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            client.check_health().unwrap();
            if let Some(event) = client.poll_events_with_timing().pop() {
                return event;
            }
            assert!(Instant::now() < deadline, "timed out waiting for an event");
            thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn sync_send_is_one_rpc_call_per_action() {
        let (url, server) = mock_rpc(vec![
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_sendRawTransactionSync", receipt("0x1")),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        let event = wait_for_event(&mut client);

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
        let event = wait_for_event(&mut client);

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
            (
                "eth_getTransactionCount",
                json!({"error": {"code": -32005, "message": "rate limited"}}),
            ),
            ("eth_getTransactionCount", json!({"result": "0x5"})),
            ("eth_sendRawTransactionSync", receipt("0x1")),
        ]);
        let mut client = client(&url);

        cancel(&mut client);
        assert!(
            wait_for_fatal(&mut client)
                .message()
                .contains("insufficient funds")
        );
        // Shutdown cancels: the nonce re-fetch fails, then the next one sends.
        cancel(&mut client);
        assert!(
            wait_for_fatal(&mut client)
                .message()
                .contains("rate limited")
        );
        cancel(&mut client);
        wait_for_event(&mut client);

        let params = server.join().unwrap();
        assert_eq!(params[1], params[4], "reuses the unmined nonce");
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
