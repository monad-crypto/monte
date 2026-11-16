//! Kuru Relay's REST API (<https://docs.kuru.io/api/relay/rest>): log the
//! trading EOA in, then submit signed wallet intents, which Relay broadcasts
//! with its own gas.
//!
//! Login signs Relay's challenge with `personal_sign` and exchanges it for a
//! JWT scoped to the traded account (`uid`). An unscoped token gets the
//! wallet-only quota of one request a second; a scoped one gets the account's
//! 250. The token is renewed before it expires and never logged.
//!
//! `BROADCAST` only means Relay scheduled the transaction; the caller polls
//! its receipt like any other send.

use crate::evm::EvmError;
use crate::evm::eip712::personal_message_digest;
use crate::evm::signer::EvmLocalSigner;
use serde_json::{Value, json};
use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub(crate) const MAINNET_URL: &str = "https://relay.mainnet.kuru.io";
pub(crate) const TESTNET_URL: &str = "https://relay.testnet.kuru.io";
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
/// Probe idle connections, so a NAT or firewall on the path does not forget
/// one silently and a dead one is found while idle, not when an order is
/// written to it.
const TCP_KEEPALIVE: Duration = Duration::from_secs(30);
/// Log in again once a token has less than this left, so a send never races
/// its expiry.
const TOKEN_RENEW_MARGIN: Duration = Duration::from_secs(120);

/// Relay's base URL: `KURU_RELAY_URL`, else the one for `chain_id`.
pub(crate) fn base_url(configured: Option<String>, chain_id: u64) -> Result<String, String> {
    if let Some(url) = configured.filter(|url| !url.trim().is_empty()) {
        return Ok(url.trim().trim_end_matches('/').to_owned());
    }
    match chain_id {
        143 => Ok(MAINNET_URL.to_owned()),
        10_143 => Ok(TESTNET_URL.to_owned()),
        _ => Err(format!(
            "no Kuru Relay is known for chain {chain_id}; set KURU_RELAY_URL"
        )),
    }
}

/// A Relay refusal, by its stable `code`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RelayError {
    pub code: String,
    pub message: String,
    pub http_status: Option<u16>,
    pub retryable: bool,
    pub retry_after: Option<Duration>,
    /// For `UNKNOWN`: the transaction Relay may have broadcast.
    pub candidate_tx_hash: Option<String>,
}

impl RelayError {
    fn transport(message: String) -> Self {
        Self {
            code: "TRANSPORT".to_owned(),
            message,
            http_status: None,
            retryable: false,
            retry_after: None,
            candidate_tx_hash: None,
        }
    }

    /// A failed `send` to `path`, with the error's whole cause chain.
    ///
    /// Only a connect failure (`CONNECT`) is retryable: the TCP or TLS
    /// connection was never set up, so Relay saw nothing. Every other failure
    /// (a timeout, a reset once connected) may come after Relay received the
    /// intent and broadcast it. Relay does not deduplicate intents, so a
    /// resend could broadcast a second copy, and whichever lands second fails
    /// with `NonceTooLow`; if that is the copy we poll, an order that rests
    /// reads as rejected. Those stay fatal `TRANSPORT` errors.
    ///
    /// A pooled connection found closed before the request is written needs
    /// no retry here: hyper-util (`retry_canceled_requests`, on by default and
    /// left on by reqwest) resends it on a fresh connection. One that fails
    /// after the request was written ("connection closed before message
    /// completed") is ambiguous and stays fatal. Relay's front end closed an
    /// idle connection cleanly after 400 s when measured (2026-11), well past
    /// the pool's 90 s idle limit, so a server-side idle close should not
    /// reach that case; [`TCP_KEEPALIVE`] covers a middlebox that drops one
    /// silently.
    fn from_send(path: &str, error: &reqwest::Error) -> Self {
        let message = format!("{path}: {}", error_chain(error));
        if error.is_connect() {
            Self {
                code: "CONNECT".to_owned(),
                retryable: true,
                ..Self::transport(message)
            }
        } else {
            Self::transport(message)
        }
    }

    pub(crate) fn is_authentication(&self) -> bool {
        self.code == "AUTHENTICATION_FAILED"
    }
}

impl fmt::Display for RelayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Kuru Relay {}", self.code)?;
        if let Some(status) = self.http_status {
            write!(f, " (HTTP {status})")?;
        }
        write!(f, ": {}", self.message)
    }
}

impl From<EvmError> for RelayError {
    fn from(error: EvmError) -> Self {
        Self::transport(error.to_string())
    }
}

/// What Relay did with a submission it did not refuse.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Submitted {
    /// Scheduled for broadcast as `tx_hash`.
    Broadcast { tx_hash: String },
    /// Relay cannot tell whether the node took `tx_hash`
    /// (`BROADCAST_RESULT_UNKNOWN`); its receipt is the only answer.
    Unknown { tx_hash: String },
}

impl Submitted {
    pub(crate) fn tx_hash(&self) -> &str {
        match self {
            Self::Broadcast { tx_hash } | Self::Unknown { tx_hash } => tx_hash,
        }
    }
}

#[derive(Clone)]
struct Session {
    token: String,
    expires_at: SystemTime,
}

/// A logged-in trading EOA.
#[derive(Clone)]
pub(crate) struct RelayClient {
    http: reqwest::blocking::Client,
    base_url: String,
    signer: EvmLocalSigner,
    /// The account the token is scoped to (`uid`). `None` logs in wallet-only,
    /// as onboarding must before the EOA has `TRADE` on any account.
    account_id: Option<u64>,
    session: Option<Session>,
}

impl RelayClient {
    pub(crate) fn new(
        base_url: String,
        signer: EvmLocalSigner,
        account_id: Option<u64>,
    ) -> Result<Self, RelayError> {
        let http = reqwest::blocking::Client::builder()
            .timeout(HTTP_TIMEOUT)
            .tcp_keepalive(TCP_KEEPALIVE)
            .build()
            .map_err(|error| RelayError::transport(error.to_string()))?;
        Ok(Self {
            http,
            base_url,
            signer,
            account_id,
            session: None,
        })
    }

    pub(crate) fn signer(&self) -> &EvmLocalSigner {
        &self.signer
    }

    /// Log in unless the current token has a while left.
    pub(crate) fn ensure_session(&mut self) -> Result<(), RelayError> {
        let fresh = self.session.as_ref().is_some_and(|session| {
            session
                .expires_at
                .duration_since(SystemTime::now())
                .is_ok_and(|left| left > TOKEN_RENEW_MARGIN)
        });
        if fresh { Ok(()) } else { self.login() }
    }

    /// A client already holding a long-lived token, so tests can skip login.
    #[cfg(test)]
    pub(crate) fn with_test_session(mut self) -> Self {
        self.session = Some(Session {
            token: "jwt-test".to_owned(),
            expires_at: SystemTime::now() + Duration::from_secs(3600),
        });
        self
    }

    /// Forget the token, so the next send logs in again.
    pub(crate) fn drop_session(&mut self) {
        self.session = None;
    }

    fn login(&mut self) -> Result<(), RelayError> {
        let wallet = self.signer.address_hex();
        let challenge = self.post("/auth/challenge", None, &json!({ "wallet": wallet }))?;
        let field = |value: &Value, name: &str| -> Result<String, RelayError> {
            value[name]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| RelayError::transport(format!("Relay login response has no {name}")))
        };
        let message = field(&challenge, "message")?;
        let signature = self
            .signer
            .sign_digest(&personal_message_digest(message.as_bytes()))?;
        let mut exchange = json!({
            "challengeId": field(&challenge, "challengeId")?,
            "signature": format!("0x{}", hex::encode(signature)),
        });
        if let Some(account_id) = self.account_id {
            exchange["uid"] = json!(account_id.to_string());
        }
        let token = self.post("/auth/token", None, &exchange)?;
        if !field(&token, "wallet")?.eq_ignore_ascii_case(&wallet) {
            return Err(RelayError::transport(
                "Relay issued a token for a different wallet".to_owned(),
            ));
        }
        let expires_at = parse_timestamp(&field(&token, "expiresAt")?)?;
        self.session = Some(Session {
            token: field(&token, "accessToken")?,
            expires_at,
        });
        Ok(())
    }

    /// `POST /relay`: submit `payload` as `method` under a new request ID.
    pub(crate) fn submit(
        &mut self,
        method: &str,
        payload: &Value,
    ) -> Result<Submitted, RelayError> {
        self.submit_with_authorization(method, payload, Value::Null)
    }

    /// [`Self::submit`], carrying a signed EIP-7702 `authorization7702`.
    pub(crate) fn submit_with_authorization(
        &mut self,
        method: &str,
        payload: &Value,
        authorization7702: Value,
    ) -> Result<Submitted, RelayError> {
        self.ensure_session()?;
        let token = self.session.as_ref().map(|session| session.token.clone());
        let body = json!({
            "requestId": uuid_v7(now_ms(), rand::random()),
            "method": method,
            "wallet": self.signer.address_hex(),
            "payload": payload,
            "authorization7702": authorization7702,
        });
        let reply = self.post("/relay", token.as_deref(), &body)?;
        let tx_hash = reply["txHash"].as_str().map(str::to_owned);
        match (reply["status"].as_str(), tx_hash) {
            (Some("BROADCAST"), Some(tx_hash)) => Ok(Submitted::Broadcast { tx_hash }),
            _ => Err(RelayError::transport(format!(
                "unexpected Relay response: {reply}"
            ))),
        }
    }

    /// POST JSON, turning any refusal into a [`RelayError`]. That includes an
    /// `UNKNOWN` result, whose candidate hash
    /// [`RelayError::unknown_broadcast`] recovers for the caller to poll.
    fn post(&self, path: &str, token: Option<&str>, body: &Value) -> Result<Value, RelayError> {
        let mut request = self
            .http
            .post(format!("{}{path}", self.base_url))
            .json(body);
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        let response = request
            .send()
            .map_err(|error| RelayError::from_send(path, &error))?;
        let status = response.status();
        let text = response
            .text()
            .map_err(|error| RelayError::transport(format!("{path}: {}", error_chain(&error))))?;
        let value: Value = serde_json::from_str(&text).unwrap_or(Value::Null);
        let refused = !status.is_success()
            || matches!(value["status"].as_str(), Some("REJECTED" | "UNKNOWN"));
        if !refused {
            return Ok(value);
        }
        Err(RelayError {
            code: value["code"].as_str().unwrap_or("HTTP_ERROR").to_owned(),
            message: value["message"]
                .as_str()
                .map_or_else(|| truncate(&text, 200), str::to_owned),
            http_status: Some(status.as_u16()),
            retryable: value["retryable"].as_bool().unwrap_or(false),
            retry_after: value["retryAfterMs"].as_u64().map(Duration::from_millis),
            candidate_tx_hash: value["candidateTxHash"].as_str().map(str::to_owned),
        })
    }
}

impl RelayError {
    /// No answer from Relay itself once the request may have reached it: a
    /// failure after the connection was set up (`TRANSPORT`), or an error
    /// without Relay's JSON body (`HTTP_ERROR`, such as a proxy's 502).
    /// Relay may have broadcast the intent.
    pub(crate) fn reply_lost(&self) -> bool {
        matches!(self.code.as_str(), "TRANSPORT" | "HTTP_ERROR")
    }

    /// The candidate transaction of an `UNKNOWN` result: it may have been
    /// broadcast, so it is polled rather than reported failed.
    pub(crate) fn unknown_broadcast(&self) -> Option<Submitted> {
        (self.code == "BROADCAST_RESULT_UNKNOWN")
            .then(|| self.candidate_tx_hash.clone())
            .flatten()
            .map(|tx_hash| Submitted::Unknown { tx_hash })
    }
}

/// `error` and each of its sources, joined by `: `, so a log line shows the
/// root cause (refused, reset, TLS, ...) and not only reqwest's summary.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut chain = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        chain.push_str(": ");
        chain.push_str(&cause.to_string());
        source = cause.source();
    }
    chain
}

fn truncate(text: &str, max: usize) -> String {
    text.chars().take(max).collect()
}

fn parse_timestamp(value: &str) -> Result<SystemTime, RelayError> {
    let parsed = chrono::DateTime::parse_from_rfc3339(value)
        .map_err(|error| RelayError::transport(format!("bad Relay expiresAt {value}: {error}")))?;
    let millis = u64::try_from(parsed.timestamp_millis()).unwrap_or(0);
    Ok(UNIX_EPOCH + Duration::from_millis(millis))
}

pub(crate) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// A lowercase UUIDv7: the millisecond time, then version, variant, and
/// `random`'s bits.
fn uuid_v7(now_ms: u64, random: [u8; 16]) -> String {
    let mut bytes = random;
    bytes[..6].copy_from_slice(&now_ms.to_be_bytes()[2..]);
    bytes[6] = 0x70 | (bytes[6] & 0x0f);
    bytes[8] = 0x80 | (bytes[8] & 0x3f);
    let hex = hex::encode(bytes);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread::JoinHandle;
    use std::time::Instant;

    /// One request a mock Relay received.
    #[derive(Debug)]
    pub(crate) struct Received {
        pub at: Instant,
        pub authorization: Option<String>,
        pub body: Value,
    }

    /// Answer each `(path, status, reply)` in order, one connection per
    /// request, and return what was received. A string `reply` is sent raw,
    /// not as JSON, like a proxy's error page.
    pub(crate) fn mock_relay(
        script: Vec<(&'static str, u16, Value)>,
    ) -> (String, JoinHandle<Vec<Received>>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let mut received = Vec::new();
            for (path, status, reply) in script {
                let deadline = Instant::now() + Duration::from_secs(10);
                let (mut stream, _) = loop {
                    match listener.accept() {
                        Ok(connection) => break connection,
                        Err(e)
                            if e.kind() == std::io::ErrorKind::WouldBlock
                                && Instant::now() < deadline =>
                        {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(e) => panic!("mock Relay did not receive {path}: {e}"),
                    }
                };
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    stream.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                }
                let headers = String::from_utf8(request).unwrap();
                let header = |name: &str| {
                    headers.lines().find_map(|line| {
                        let (key, value) = line.split_once(':')?;
                        key.eq_ignore_ascii_case(name)
                            .then(|| value.trim().to_owned())
                    })
                };
                let length: usize = header("content-length").unwrap().parse().unwrap();
                let mut body = vec![0; length];
                stream.read_exact(&mut body).unwrap();
                let request_path = headers
                    .lines()
                    .next()
                    .unwrap()
                    .split(' ')
                    .nth(1)
                    .unwrap()
                    .to_owned();
                assert_eq!(request_path, path);
                received.push(Received {
                    at: Instant::now(),
                    authorization: header("authorization"),
                    body: serde_json::from_slice(&body).unwrap(),
                });
                let body = match reply {
                    Value::String(text) => text,
                    reply => reply.to_string(),
                };
                write!(
                    stream,
                    "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\n\
                     Connection: close\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
            received
        });
        (url, handle)
    }

    /// A URL nothing listens on, so every connect is refused. Port 1 is
    /// outside the ephemeral range, so unlike a freed ephemeral port it
    /// cannot be handed to another test's mock.
    pub(crate) const UNBOUND_URL: &str = "http://127.0.0.1:1";

    /// Read each request in full and close its connection without answering,
    /// as when a connection is reset after the request was sent. Waits up to
    /// 10 s for the first connection, then counts any that follow within
    /// 300 ms, three times the default retry wait. Returns the count.
    pub(crate) fn dropping_relay() -> (String, JoinHandle<usize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let handle = std::thread::spawn(move || {
            let mut deadline = Instant::now() + Duration::from_secs(10);
            let mut connections = 0;
            while Instant::now() < deadline {
                let Ok((mut stream, _)) = listener.accept() else {
                    std::thread::sleep(Duration::from_millis(5));
                    continue;
                };
                connections += 1;
                // A client that gives up mid-request only ends this one.
                let _ = read_request(&mut stream);
                deadline = Instant::now() + Duration::from_millis(300);
            }
            connections
        });
        (url, handle)
    }

    /// Read one request's headers and body from `stream`.
    fn read_request(stream: &mut std::net::TcpStream) -> std::io::Result<()> {
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte)?;
            request.push(byte[0]);
        }
        let length = String::from_utf8_lossy(&request)
            .to_ascii_lowercase()
            .lines()
            .find_map(|line| line.strip_prefix("content-length:")?.trim().parse().ok())
            .unwrap_or(0);
        stream.read_exact(&mut vec![0; length])
    }

    pub(crate) fn signer() -> EvmLocalSigner {
        EvmLocalSigner::from_private_key_hex(&format!("{:064x}", 1)).unwrap()
    }

    pub(crate) const WALLET: &str = "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf";

    pub(crate) fn login_script(expires_at: &str) -> Vec<(&'static str, u16, Value)> {
        vec![
            (
                "/auth/challenge",
                200,
                json!({"challengeId": "8c4a11c6eb574d16972fac2a8c85a6dc", "message": "sign me", "expiresAt": "2099-01-01T00:00:00Z"}),
            ),
            (
                "/auth/token",
                200,
                json!({"accessToken": "jwt-1", "tokenType": "Bearer", "expiresAt": expires_at, "wallet": WALLET}),
            ),
        ]
    }

    pub(crate) fn broadcast(tx_hash: &str) -> (&'static str, u16, Value) {
        (
            "/relay",
            200,
            json!({"requestId": "x", "status": "BROADCAST", "txHash": tx_hash, "sponsorAddress": WALLET, "sponsorNonce": "1", "transactionType": "DYNAMIC_FEE"}),
        )
    }

    #[test]
    fn logs_in_scoped_to_the_account_then_submits_with_the_token() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push(broadcast("0xaa"));
        script.push(broadcast("0xbb"));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), Some(77)).unwrap();

        let first = client.submit("wallet.execute_batch", &json!({})).unwrap();
        let second = client.submit("wallet.execute_batch", &json!({})).unwrap();

        assert_eq!(first.tx_hash(), "0xaa");
        assert_eq!(second.tx_hash(), "0xbb");
        let received = server.join().unwrap();
        assert_eq!(received[0].body, json!({"wallet": WALLET}));
        assert_eq!(received[1].body["uid"], "77");
        assert_eq!(
            received[1].body["challengeId"],
            "8c4a11c6eb574d16972fac2a8c85a6dc"
        );
        let signature = signer()
            .sign_digest(&personal_message_digest(b"sign me"))
            .unwrap();
        assert_eq!(
            received[1].body["signature"],
            format!("0x{}", hex::encode(signature))
        );
        // One login serves both sends.
        for send in &received[2..] {
            assert_eq!(send.authorization.as_deref(), Some("Bearer jwt-1"));
            assert_eq!(send.body["wallet"], WALLET);
            assert_eq!(send.body["method"], "wallet.execute_batch");
            assert_eq!(send.body["authorization7702"], Value::Null);
        }
        assert_ne!(received[2].body["requestId"], received[3].body["requestId"]);
    }

    #[test]
    fn a_token_near_expiry_is_renewed_before_the_send() {
        let soon = chrono::Utc::now() + chrono::Duration::seconds(30);
        let mut script = login_script(&soon.to_rfc3339());
        script.extend(login_script("2099-01-01T00:00:00Z"));
        script.push(broadcast("0xaa"));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), Some(77)).unwrap();

        client.ensure_session().unwrap();
        client.submit("wallet.execute_batch", &json!({})).unwrap();

        assert_eq!(server.join().unwrap().len(), 5);
    }

    #[test]
    fn refusals_carry_their_code_and_retry_advice() {
        let mut script = login_script("2099-01-01T00:00:00Z");
        script.push((
            "/relay",
            429,
            json!({"requestId": null, "status": "REJECTED", "code": "RATE_LIMITED", "message": "slow down", "retryable": true, "retryAfterMs": 250, "candidateTxHash": null}),
        ));
        script.push((
            "/relay",
            503,
            json!({"requestId": null, "status": "UNKNOWN", "code": "BROADCAST_RESULT_UNKNOWN", "message": "?", "retryable": false, "retryAfterMs": null, "candidateTxHash": "0xcc"}),
        ));
        let (url, server) = mock_relay(script);
        let mut client = RelayClient::new(url, signer(), Some(77)).unwrap();

        let limited = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(limited.code, "RATE_LIMITED");
        assert!(limited.retryable);
        assert_eq!(limited.retry_after, Some(Duration::from_millis(250)));
        assert_eq!(limited.unknown_broadcast(), None);

        let unknown = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();
        assert_eq!(
            unknown.unknown_broadcast(),
            Some(Submitted::Unknown {
                tx_hash: "0xcc".into()
            })
        );
        server.join().unwrap();
    }

    #[test]
    fn a_refused_connection_is_a_retryable_connect_error_with_its_cause() {
        let mut client = RelayClient::new(UNBOUND_URL.to_owned(), signer(), Some(77))
            .unwrap()
            .with_test_session();

        let error = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();

        assert_eq!(error.code, "CONNECT");
        assert!(error.retryable);
        assert_eq!(error.http_status, None);
        assert!(error.message.starts_with("/relay: "), "{error}");
        // reqwest's summary alone does not name the cause; the chain does.
        assert!(error.message.contains("Connection refused"), "{error}");
    }

    #[test]
    fn a_connection_closed_after_the_request_is_a_fatal_transport_error() {
        let (url, server) = dropping_relay();
        let mut client = RelayClient::new(url, signer(), Some(77))
            .unwrap()
            .with_test_session();

        let error = client
            .submit("wallet.execute_batch", &json!({}))
            .unwrap_err();

        assert_eq!(error.code, "TRANSPORT");
        assert!(!error.retryable);
        assert!(error.message.contains("connection closed"), "{error}");
        assert_eq!(server.join().unwrap(), 1);
    }

    #[test]
    fn uuid_v7_is_canonical() {
        let id = uuid_v7(0x0192_3456_789a, [0xff; 16]);
        assert_eq!(id, "01923456-789a-7fff-bfff-ffffffffffff");
    }

    #[test]
    fn base_url_follows_the_chain_unless_configured() {
        assert_eq!(base_url(None, 143).unwrap(), MAINNET_URL);
        assert_eq!(base_url(None, 10_143).unwrap(), TESTNET_URL);
        assert!(base_url(None, 1).is_err());
        assert_eq!(
            base_url(Some("http://relay.local/".into()), 1).unwrap(),
            "http://relay.local"
        );
    }
}
