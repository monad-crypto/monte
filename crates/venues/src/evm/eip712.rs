//! EIP-712 typed-data hashing for structs of static fields.
//!
//! Every field a venue signs here is a static ABI type (address, uintN, intN),
//! so a struct's encoding is its fields' words in order.

use super::abi::{Word, address_word, keccak_signature, uint_word};
use sha3::{Digest, Keccak256};

/// An `EIP712Domain(string name,string version,uint256 chainId,address
/// verifyingContract)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Eip712Domain {
    pub name: String,
    pub version: String,
    pub chain_id: u64,
    pub verifying_contract: [u8; 20],
}

impl Eip712Domain {
    pub fn separator(&self) -> Word {
        struct_hash(
            "EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)",
            &[
                keccak_signature(&self.name),
                keccak_signature(&self.version),
                uint_word(u128::from(self.chain_id)),
                address_word(&self.verifying_contract),
            ],
        )
    }
}

/// `hashStruct`: the type hash of `type_signature`, then each field's word.
pub fn struct_hash(type_signature: &str, fields: &[Word]) -> Word {
    let mut hasher = Keccak256::new();
    hasher.update(keccak_signature(type_signature));
    for field in fields {
        hasher.update(field);
    }
    hasher.finalize().into()
}

/// The digest an EIP-712 signature signs: `keccak256(0x1901 ‖ domain ‖ struct)`.
pub fn typed_data_digest(domain_separator: &Word, struct_hash: &Word) -> Word {
    let mut hasher = Keccak256::new();
    hasher.update([0x19, 0x01]);
    hasher.update(domain_separator);
    hasher.update(struct_hash);
    hasher.finalize().into()
}

/// The digest EIP-191 `personal_sign` signs for `message`.
pub fn personal_message_digest(message: &[u8]) -> Word {
    let mut hasher = Keccak256::new();
    hasher.update(format!("\x19Ethereum Signed Message:\n{}", message.len()));
    hasher.update(message);
    hasher.finalize().into()
}
