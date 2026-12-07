//! Signing helpers shared by the API-key venues (Binance, Bybit, Kraken, OKX).

pub use crate::strategy_key::api_key_fingerprint;

use sha2::Digest;
use sha2::digest::{Output, core_api::BlockSizeUser};
use zeroize::Zeroizing;

/// RFC 2104 HMAC over the hash `D` (for example `Sha256` or `Sha512`). The
/// padded key copies are zeroed on drop.
pub(crate) fn hmac<D: Digest + BlockSizeUser>(key: &[u8], data: &[u8]) -> Output<D> {
    let block = D::block_size();
    let mut key_block = Zeroizing::new(vec![0u8; block]);
    if key.len() > block {
        let hashed = D::digest(key);
        key_block[..hashed.len()].copy_from_slice(&hashed);
    } else {
        key_block[..key.len()].copy_from_slice(key);
    }
    let inner_pad = Zeroizing::new(key_block.iter().map(|b| b ^ 0x36).collect::<Vec<u8>>());
    let outer_pad = Zeroizing::new(key_block.iter().map(|b| b ^ 0x5c).collect::<Vec<u8>>());

    let mut inner = D::new();
    inner.update(&*inner_pad);
    inner.update(data);
    let inner_digest = inner.finalize();

    let mut outer = D::new();
    outer.update(&*outer_pad);
    outer.update(&inner_digest);
    outer.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Sha256, Sha512};

    /// RFC 4231 test cases 1, 2, and 6 (a key longer than the block).
    #[test]
    fn hmac_matches_rfc_4231_vectors() {
        let cases: [(&[u8], &[u8], &str, &str); 3] = [
            (
                &[0x0b; 20],
                b"Hi There",
                "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
                "87aa7cdea5ef619d4ff0b4241a1d6cb02379f4e2ce4ec2787ad0b30545e17cde\
                 daa833b7d6b8a702038b274eaea3f4e4be9d914eeb61f1702e696c203a126854",
            ),
            (
                b"Jefe",
                b"what do ya want for nothing?",
                "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
                "164b7a7bfcf819e2e395fbe73b56e0a387bd64222e831fd610270cd7ea250554\
                 9758bf75c05a994a6d034f65f8f0e6fdcaeab1a34d4a6b4b636e070a38bce737",
            ),
            (
                &[0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First",
                "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54",
                "80b24263c7c1a3ebb71493c1dd7be8b49b46d1f41b4aeec1121b013783f8f352\
                 6b56d037e05f2598bd0fd2215d6a1e5295e64f73f63f0aec8b915a985d786598",
            ),
        ];
        for (key, data, sha256, sha512) in cases {
            assert_eq!(hex::encode(hmac::<Sha256>(key, data)), sha256);
            assert_eq!(hex::encode(hmac::<Sha512>(key, data)), sha512);
        }
    }

    #[test]
    fn fingerprint_is_short_hex_of_the_trimmed_key() {
        assert_eq!(api_key_fingerprint(" key "), api_key_fingerprint("key"));
        assert_eq!(api_key_fingerprint("key").len(), 16);
    }
}
