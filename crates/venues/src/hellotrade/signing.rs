//! HelloTrade's signed payloads: an EIP-712 `Order`, `OrderCancel`, or
//! `LeverageUpdate` over the vault domain, or an EIP-191 message for
//! authentication and mass cancels.
//!
//! Every request carries `{sig, payload}`: the signature over the struct, and
//! the struct ABI-encoded behind a one-byte type discriminator.

use crate::evm::abi::{Word, address_word, int_word, uint_word};
use crate::evm::eip712::{Eip712Domain, personal_message_digest, struct_hash, typed_data_digest};
use crate::evm::hex::{checksum_address_hex, hex_data};
use crate::evm::signer::EvmLocalSigner;
use serde_json::{Value, json};

const ORDER_TYPE: &str = "Order(address account,uint32 market,int256 size,uint256 limitPrice,uint256 nonce,uint256 deadline,uint256 flags)";
const ORDER_CANCEL_TYPE: &str =
    "OrderCancel(address account,uint32 market,uint64 orderId,uint256 nonce,uint256 deadline)";
const LEVERAGE_UPDATE_TYPE: &str = "LeverageUpdate(address account,uint32 market,uint32 leverage,uint256 flags,uint256 nonce,uint256 deadline)";

const PLACE_ORDER_PAYLOAD: u8 = 0;
const ORDER_CANCEL_PAYLOAD: u8 = 1;
const SIMPLE_SIGNATURE_PAYLOAD: u8 = 2;
const LEVERAGE_UPDATE_PAYLOAD: u8 = 4;

/// An order's signed fields. `flags` is always 0 here: cross margin, not
/// reduce-only, unmanaged, `Limit` (post-only is not signed).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OrderFields {
    pub market: u32,
    /// Positive to buy, negative to sell, in the instrument's quantity units.
    pub size: i128,
    /// 18 decimals.
    pub limit_price: u128,
    pub nonce: u64,
    pub deadline: u64,
}

/// A signature and the payload it signs, as every signed request carries it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SignedPayload {
    signature: [u8; 65],
    payload: Vec<u8>,
}

impl SignedPayload {
    pub(crate) fn to_json(&self) -> Value {
        json!({"sig": hex_data(self.signature), "payload": hex_data(&self.payload)})
    }
}

/// The strategy's key, signing for the account it trades.
#[derive(Clone)]
pub(crate) struct HelloTradeSigner {
    key: EvmLocalSigner,
    account: [u8; 20],
    domain_separator: Word,
}

impl HelloTradeSigner {
    pub(crate) fn new(private_key_hex: &str, vault_domain: &Eip712Domain) -> Result<Self, String> {
        let key =
            EvmLocalSigner::from_private_key_hex(private_key_hex).map_err(|e| e.to_string())?;
        Ok(Self {
            account: key.address(),
            key,
            domain_separator: vault_domain.separator(),
        })
    }

    /// The account in EIP-55 form, as authentication messages spell it.
    pub(crate) fn account_hex(&self) -> String {
        checksum_address_hex(&self.account)
    }

    pub(crate) fn order(&self, order: &OrderFields) -> Result<SignedPayload, String> {
        let fields = [
            address_word(&self.account),
            uint_word(u128::from(order.market)),
            int_word(order.size),
            uint_word(order.limit_price),
            uint_word(u128::from(order.nonce)),
            uint_word(u128::from(order.deadline)),
            uint_word(0),
        ];
        self.typed(PLACE_ORDER_PAYLOAD, ORDER_TYPE, &fields)
    }

    /// Cancel `order_id`: the exchange order ID or our trader order ID,
    /// whichever the request names.
    pub(crate) fn cancel(
        &self,
        market: u32,
        order_id: u64,
        nonce: u64,
        deadline: u64,
    ) -> Result<SignedPayload, String> {
        let fields = [
            address_word(&self.account),
            uint_word(u128::from(market)),
            uint_word(u128::from(order_id)),
            uint_word(u128::from(nonce)),
            uint_word(u128::from(deadline)),
        ];
        self.typed(ORDER_CANCEL_PAYLOAD, ORDER_CANCEL_TYPE, &fields)
    }

    /// Set the market's cross-margin leverage, signed in hundredths (500 is
    /// 5x). `flags` 0 selects cross margin.
    pub(crate) fn leverage_update(
        &self,
        market: u32,
        leverage_hundredths: u32,
        nonce: u64,
        deadline: u64,
    ) -> Result<SignedPayload, String> {
        let fields = [
            address_word(&self.account),
            uint_word(u128::from(market)),
            uint_word(u128::from(leverage_hundredths)),
            uint_word(0),
            uint_word(u128::from(nonce)),
            uint_word(u128::from(deadline)),
        ];
        self.typed(LEVERAGE_UPDATE_PAYLOAD, LEVERAGE_UPDATE_TYPE, &fields)
    }

    /// The EIP-191 signature `authenticate` and `cancelAll` carry: it signs
    /// `{account}:{nonce}`, and the payload adds the deadline.
    pub(crate) fn simple(&self, nonce: u64, deadline: u64) -> Result<SignedPayload, String> {
        let message = format!("{}:{nonce}", self.account_hex());
        let signature = self
            .key
            .sign_digest(&personal_message_digest(message.as_bytes()))
            .map_err(|e| e.to_string())?;
        Ok(SignedPayload {
            signature,
            payload: payload(
                SIMPLE_SIGNATURE_PAYLOAD,
                &[
                    address_word(&self.account),
                    uint_word(u128::from(nonce)),
                    uint_word(u128::from(deadline)),
                ],
            ),
        })
    }

    /// An EIP-191 `personal_sign` of `message`, as HelloTrade's signed REST
    /// requests carry it.
    #[cfg(test)]
    pub(crate) fn personal(&self, message: &[u8]) -> Result<[u8; 65], String> {
        self.key
            .sign_digest(&personal_message_digest(message))
            .map_err(|e| e.to_string())
    }

    fn typed(
        &self,
        kind: u8,
        type_signature: &str,
        fields: &[Word],
    ) -> Result<SignedPayload, String> {
        let digest =
            typed_data_digest(&self.domain_separator, &struct_hash(type_signature, fields));
        let signature = self.key.sign_digest(&digest).map_err(|e| e.to_string())?;
        Ok(SignedPayload {
            signature,
            payload: payload(kind, fields),
        })
    }
}

fn payload(kind: u8, fields: &[Word]) -> Vec<u8> {
    let mut output = Vec::with_capacity(1 + 32 * fields.len());
    output.push(kind);
    for field in fields {
        output.extend_from_slice(field);
    }
    output
}

/// Signed-request nonces: millisecond timestamps, unique per wallet. Two
/// requests in one millisecond take the next free one; the request rate keeps
/// that far inside the venue's one-minute tolerance for future nonces.
#[derive(Debug, Default)]
pub(crate) struct NonceClock {
    last: u64,
}

impl NonceClock {
    pub(crate) fn next(&mut self, now_ms: u64) -> u64 {
        self.last = now_ms.max(self.last + 1);
        self.last
    }
}
