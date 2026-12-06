//! Kraken REST API v0 signing (HMAC-SHA512) and monotonic nonce generation.
//!
//! Private REST requests carry two headers:
//! - `API-Key`: the public API key;
//! - `API-Sign`: `base64(HMAC-SHA512(base64_decode(secret), path || SHA256(nonce || body)))`.
//!
//! Nonces must be strictly increasing per API key. A process-wide atomic
//! counter initialized from the wall clock in microseconds keeps requests from
//! the order-entry worker and the wallet-balance poller ordered without
//! sharing a lock.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use sha2::{Digest, Sha256, Sha512};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use zeroize::Zeroizing;

/// HMAC-SHA512 block size in bytes (RFC 2104 / FIPS 180-4).
const SHA512_BLOCK_BYTES: usize = 128;

static LAST_NONCE: AtomicU64 = AtomicU64::new(0);

/// A strictly increasing microsecond nonce for Kraken private REST calls.
pub(crate) fn next_nonce() -> u64 {
    let now_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64;
    let mut prev = LAST_NONCE.load(Ordering::Relaxed);
    loop {
        let next = now_us.max(prev.saturating_add(1));
        match LAST_NONCE.compare_exchange_weak(prev, next, Ordering::SeqCst, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(current) => prev = current,
        }
    }
}

/// Credentials for signing Kraken private REST requests.
#[derive(Clone)]
pub struct KrakenCredentials {
    pub(crate) api_key: String,
    secret_bytes: Zeroizing<Vec<u8>>,
}

impl KrakenCredentials {
    /// Decode and validate a Kraken API key and base64-encoded secret.
    pub fn new(api_key: &str, api_secret_b64: &str) -> Result<Self, String> {
        let api_key = api_key.trim();
        if api_key.is_empty() {
            return Err("Kraken API key is empty".to_owned());
        }
        let secret_bytes = BASE64
            .decode(api_secret_b64.trim())
            .map_err(|error| format!("Kraken API secret is not valid base64: {error}"))?;
        if secret_bytes.is_empty() {
            return Err("Kraken API secret decoded to empty bytes".to_owned());
        }
        Ok(Self {
            api_key: api_key.to_owned(),
            secret_bytes: Zeroizing::new(secret_bytes),
        })
    }

    pub fn api_key(&self) -> &str {
        &self.api_key
    }

    /// Compute the `API-Sign` header for a private REST call to `url_path`
    /// (e.g. `"/0/private/GetWebSocketsToken"`) with `nonce` and raw request
    /// `body`.
    pub fn sign(&self, url_path: &str, nonce: u64, body: &str) -> String {
        let mut sha256 = Sha256::new();
        sha256.update(nonce.to_string().as_bytes());
        sha256.update(body.as_bytes());
        let body_hash = sha256.finalize();

        let mut message = Vec::with_capacity(url_path.len() + body_hash.len());
        message.extend_from_slice(url_path.as_bytes());
        message.extend_from_slice(&body_hash);

        let mac = hmac_sha512(&self.secret_bytes, &message);
        BASE64.encode(mac)
    }
}

/// A non-secret, filesystem-safe identifier for a Kraken API key (16 lowercase
/// hex chars of SHA-256), used in wallet locks and telemetry snapshots.
pub fn api_key_fingerprint(api_key: &str) -> String {
    let digest = Sha256::digest(api_key.trim().as_bytes());
    hex::encode(&digest[..8])
}

/// RFC 2104 HMAC-SHA512.
fn hmac_sha512(key: &[u8], data: &[u8]) -> [u8; 64] {
    let mut key_block = Zeroizing::new([0u8; SHA512_BLOCK_BYTES]);
    if key.len() > SHA512_BLOCK_BYTES {
        let hashed = Sha512::digest(key);
        key_block[..hashed.len()].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }

    let mut inner_pad = Zeroizing::new([0x36u8; SHA512_BLOCK_BYTES]);
    let mut outer_pad = Zeroizing::new([0x5cu8; SHA512_BLOCK_BYTES]);
    for i in 0..SHA512_BLOCK_BYTES {
        inner_pad[i] ^= key_block[i];
        outer_pad[i] ^= key_block[i];
    }

    let mut inner = Sha512::new();
    inner.update(&*inner_pad);
    inner.update(data);
    let inner_digest = inner.finalize();

    let mut outer = Sha512::new();
    outer.update(&*outer_pad);
    outer.update(inner_digest);
    outer.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 4231 test case 1 & 2 for HMAC-SHA512.
    #[test]
    fn hmac_sha512_matches_rfc_4231_vectors() {
        let key1 = [0x0bu8; 20];
        let mac1 = hmac_sha512(&key1, b"Hi There");
        assert_eq!(
            hex::encode(mac1),
            "87aa7cdea5ef619d4ff0b4241a1d6cb02379f4e2ce4ec2787ad0b30545e17cde\
             daa833b7d6b8a702038b274eaea3f4e4be9d914eeb61f1702e696c203a126854"
        );

        let mac2 = hmac_sha512(b"Jefe", b"what do ya want for nothing?");
        assert_eq!(
            hex::encode(mac2),
            "164b7a7bfcf819e2e395fbe73b56e0a387bd64222e831fd610270cd7ea250554\
             9758bf75c05a994a6d034f65f8f0e6fdcaeab1a34d4a6b4b636e070a38bce737"
        );

        // Key longer than SHA512_BLOCK_BYTES (131 bytes of 0xaa): RFC 4231 case 6.
        let key6 = [0xaau8; 131];
        let mac6 = hmac_sha512(
            &key6,
            b"Test Using Larger Than Block-Size Key - Hash Key First",
        );
        assert_eq!(
            hex::encode(mac6),
            "80b24263c7c1a3ebb71493c1dd7be8b49b46d1f41b4aeec1121b013783f8f352\
             6b56d037e05f2598bd0fd2215d6a1e5295e64f73f63f0aec8b915a985d786598"
        );
    }

    /// Official Kraken REST API signing documentation example:
    /// https://docs.kraken.com/api/docs/guides/spot-rest-auth
    #[test]
    fn rest_signature_matches_kraken_reference_vector() {
        let secret = "kQH5HW/8p1uGOVjbgWA7FunAmGO8lsSUXNsu3eow76sz84Q18fWxnyRzBHCd3pd5nE9qa99HAZtuZuj6F1huXg==";
        let creds = KrakenCredentials::new("demo-key", secret).unwrap();
        let body = "nonce=1616492376594&ordertype=limit&pair=XBTUSD&price=37500&type=buy&volume=1.25";
        let sig = creds.sign("/0/private/AddOrder", 1616492376594, body);
        assert_eq!(
            sig,
            "4/dpxb3iT4tp/ZCVEwSnEsLxx0bqyhLpdfOpc6fn7OR8+UClSV5n9E6aSS8MPtnRfp32bAb0nmbRn6H8ndwLUQ=="
        );
    }

    #[test]
    fn nonces_are_strictly_increasing() {
        let a = next_nonce();
        let b = next_nonce();
        let c = next_nonce();
        assert!(a < b && b < c);
    }

    #[test]
    fn rejects_empty_or_malformed_credentials() {
        assert!(KrakenCredentials::new("", "AAAA").is_err());
        assert!(KrakenCredentials::new("key", "not-valid-base64!!!").is_err());
        assert!(KrakenCredentials::new("key", "").is_err());
    }
}
