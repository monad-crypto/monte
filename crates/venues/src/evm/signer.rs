//! A local secp256k1 key signing typed EIP-1559 transactions and 32-byte
//! digests, such as EIP-712 typed data and EIP-191 messages.

use super::EvmError;
use super::hex::decode_hex_data;
use k256::ecdsa::SigningKey;
use sha3::{Digest, Keccak256};

#[derive(Clone)]
pub(crate) struct EvmLocalSigner {
    signing_key: SigningKey,
    address: [u8; 20],
}

impl EvmLocalSigner {
    pub(crate) fn from_private_key_hex(private_key_hex: &str) -> Result<Self, EvmError> {
        let private_key = decode_hex_data(private_key_hex)?;
        let signing_key = SigningKey::from_slice(&private_key)
            .map_err(|error| EvmError::new(format!("invalid EVM private key: {error}")))?;
        let verifying_key = signing_key.verifying_key();
        let encoded = verifying_key.to_encoded_point(false);
        let point = encoded.as_bytes();
        if point.len() != 65 || point[0] != 4 {
            return Err(EvmError::new("invalid uncompressed public key"));
        }
        let hash = Keccak256::digest(&point[1..]);
        let mut address = [0u8; 20];
        address.copy_from_slice(&hash[12..]);
        Ok(Self {
            signing_key,
            address,
        })
    }

    pub(crate) fn address_hex(&self) -> String {
        format!("0x{}", hex::encode(self.address))
    }

    pub(crate) fn address(&self) -> [u8; 20] {
        self.address
    }

    /// A 65-byte `r ‖ s ‖ v` signature over `digest`, with low `s` and `v`
    /// 27 or 28, as `eth_sign`, `personal_sign`, and `eth_signTypedData` return.
    pub(crate) fn sign_digest(&self, digest: &[u8; 32]) -> Result<[u8; 65], EvmError> {
        let (signature, recovery_id) = self
            .signing_key
            .sign_prehash_recoverable(digest)
            .map_err(|error| EvmError::new(format!("failed to sign digest: {error}")))?;
        let mut output = [0u8; 65];
        output[..64].copy_from_slice(&signature.to_bytes());
        output[64] = 27 + u8::from(recovery_id.is_y_odd());
        Ok(output)
    }

    pub(crate) fn sign_eip1559(
        &self,
        transaction: &Eip1559Transaction,
    ) -> Result<Vec<u8>, EvmError> {
        let unsigned_payload = transaction.rlp_unsigned();
        let mut signing_payload = Vec::with_capacity(1 + unsigned_payload.len());
        signing_payload.push(0x02);
        signing_payload.extend_from_slice(&unsigned_payload);
        let digest = Keccak256::digest(&signing_payload);
        let (signature, recovery_id) = self
            .signing_key
            .sign_prehash_recoverable(&digest)
            .map_err(|error| EvmError::new(format!("failed to sign transaction: {error}")))?;
        let mut signed = Vec::new();
        signed.push(0x02);
        signed.extend_from_slice(&transaction.rlp_signed(
            recovery_id.is_y_odd() as u8,
            signature.r().to_bytes().as_slice(),
            signature.s().to_bytes().as_slice(),
        ));
        Ok(signed)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Eip1559Transaction {
    pub(crate) chain_id: u64,
    pub(crate) nonce: u64,
    pub(crate) max_priority_fee_per_gas: u128,
    pub(crate) max_fee_per_gas: u128,
    pub(crate) gas_limit: u64,
    pub(crate) to: [u8; 20],
    pub(crate) value: u128,
    pub(crate) data: Vec<u8>,
}

impl Eip1559Transaction {
    fn fields(&self) -> Vec<Vec<u8>> {
        vec![
            rlp_u128(u128::from(self.chain_id)),
            rlp_u128(u128::from(self.nonce)),
            rlp_u128(self.max_priority_fee_per_gas),
            rlp_u128(self.max_fee_per_gas),
            rlp_u128(u128::from(self.gas_limit)),
            rlp_bytes(&self.to),
            rlp_u128(self.value),
            rlp_bytes(&self.data),
            rlp_list(&[]),
        ]
    }

    pub(crate) fn rlp_unsigned(&self) -> Vec<u8> {
        rlp_list(&self.fields())
    }

    fn rlp_signed(&self, y_parity: u8, r: &[u8], s: &[u8]) -> Vec<u8> {
        let mut fields = self.fields();
        fields.extend([
            rlp_u128(u128::from(y_parity)),
            rlp_bytes_trimmed(r),
            rlp_bytes_trimmed(s),
        ]);
        rlp_list(&fields)
    }
}

pub(crate) fn rlp_u128(value: u128) -> Vec<u8> {
    if value == 0 {
        return vec![0x80];
    }
    let bytes = value.to_be_bytes();
    let first_nonzero = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len() - 1);
    rlp_bytes(&bytes[first_nonzero..])
}

pub(crate) fn rlp_bytes(bytes: &[u8]) -> Vec<u8> {
    if bytes.len() == 1 && bytes[0] < 0x80 {
        return vec![bytes[0]];
    }
    let mut output = rlp_prefix(0x80, bytes.len());
    output.extend_from_slice(bytes);
    output
}

fn rlp_bytes_trimmed(bytes: &[u8]) -> Vec<u8> {
    let first_nonzero = bytes.iter().position(|byte| *byte != 0);
    match first_nonzero {
        Some(index) => rlp_bytes(&bytes[index..]),
        None => rlp_u128(0),
    }
}

pub(crate) fn rlp_list(items: &[Vec<u8>]) -> Vec<u8> {
    let payload_len = items.iter().map(Vec::len).sum();
    let mut output = rlp_prefix(0xc0, payload_len);
    for item in items {
        output.extend_from_slice(item);
    }
    output
}

fn rlp_prefix(offset: u8, payload_len: usize) -> Vec<u8> {
    if payload_len < 56 {
        return vec![offset + payload_len as u8];
    }
    let len_bytes = usize_to_minimal_be_bytes(payload_len);
    let mut output = vec![offset + 55 + len_bytes.len() as u8];
    output.extend_from_slice(&len_bytes);
    output
}

fn usize_to_minimal_be_bytes(value: usize) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let first_nonzero = bytes
        .iter()
        .position(|byte| *byte != 0)
        .unwrap_or(bytes.len() - 1);
    bytes[first_nonzero..].to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn evm_signer_derives_address_from_private_key() {
        let signer = EvmLocalSigner::from_private_key_hex(
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .unwrap();

        assert_eq!(
            signer.address_hex(),
            "0x7e5f4552091a69125d5dfcb7b8c2659029395bdf"
        );
    }

    #[test]
    fn evm_signer_builds_typed_eip1559_transaction() {
        let signer = EvmLocalSigner::from_private_key_hex(
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .unwrap();
        let transaction = Eip1559Transaction {
            chain_id: 10_143,
            nonce: 7,
            max_priority_fee_per_gas: 1_000_000_000,
            max_fee_per_gas: 1_000_000_000,
            gas_limit: 250_000,
            to: [0x11; 20],
            value: 0,
            data: vec![0xab, 0xcd],
        };

        let raw = signer.sign_eip1559(&transaction).unwrap();

        assert_eq!(raw[0], 0x02);
        assert!(raw.len() > transaction.rlp_unsigned().len());
    }

    /// The EIP-712 example: Cow signs a Mail to Bob.
    #[test]
    fn signs_the_eip712_reference_mail() {
        use crate::evm::abi::{Word, address_word};
        use crate::evm::eip712::{Eip712Domain, struct_hash, typed_data_digest};
        use crate::evm::hex::{decode_hex_data, parse_address};
        use sha3::{Digest, Keccak256};

        let person = |name: &str, wallet: &str| -> Word {
            struct_hash(
                "Person(string name,address wallet)",
                &[
                    Keccak256::digest(name).into(),
                    address_word(&parse_address(wallet).unwrap()),
                ],
            )
        };
        let mail = struct_hash(
            "Mail(Person from,Person to,string contents)Person(string name,address wallet)",
            &[
                person("Cow", "0xCD2a3d9F938E13CD947Ec05AbC7FE734Df8DD826"),
                person("Bob", "0xbBbBBBBbbBBBbbbBbbBbbbbBBbBbbbbBbBbbBBbB"),
                Keccak256::digest("Hello, Bob!").into(),
            ],
        );
        let domain = Eip712Domain {
            name: "Ether Mail".into(),
            version: "1".into(),
            chain_id: 1,
            verifying_contract: parse_address("0xCcCCccccCCCCcCCCCCCcCcCccCcCCCcCcccccccC")
                .unwrap(),
        };
        let digest = typed_data_digest(&domain.separator(), &mail);
        assert_eq!(
            hex::encode(digest),
            "be609aee343fb3c4b28e1df9e632fca64fcfaede20f02e86244efddf30957bd2"
        );

        // The spec's private key for Cow: keccak256("cow").
        let signer =
            EvmLocalSigner::from_private_key_hex(&hex::encode(Keccak256::digest("cow"))).unwrap();
        let signature = signer.sign_digest(&digest).unwrap();
        let expected = decode_hex_data(
            "0x4355c47d63924e8a72e509b65029052eb6c299d53a04e167c5775fd466751c9d\
             07299936d304c153f6443dfa05f40ff007d72911b6f72307f996231605b915621c",
        )
        .unwrap();
        assert_eq!(signature.as_slice(), expected.as_slice());
    }

    #[test]
    fn personal_sign_matches_a_known_signature() {
        use crate::evm::eip712::personal_message_digest;
        // eth_account `Account.from_key(0x...01).sign_message("hello")`.
        let signer = EvmLocalSigner::from_private_key_hex(
            "0x0000000000000000000000000000000000000000000000000000000000000001",
        )
        .unwrap();
        let signature = signer
            .sign_digest(&personal_message_digest(b"hello"))
            .unwrap();
        assert_eq!(
            hex::encode(signature),
            "e5ddc160e4c8f92de507c7db9b982d4f9b7197bfa421864aeadc586bc96b09ae\
             0ba0c5b131650ae4994cff1839341d00f3735ef5abc62ac8fe2cf50f65208e2a1b"
        );
    }

    #[test]
    fn rlp_encoder_matches_small_known_values() {
        assert_eq!(rlp_u128(0), vec![0x80]);
        assert_eq!(rlp_u128(15), vec![0x0f]);
        assert_eq!(rlp_bytes(b"dog"), vec![0x83, b'd', b'o', b'g']);
        assert_eq!(
            rlp_list(&[rlp_bytes(b"cat"), rlp_bytes(b"dog")]),
            vec![0xc8, 0x83, b'c', b'a', b't', 0x83, b'd', b'o', b'g']
        );
    }
}
