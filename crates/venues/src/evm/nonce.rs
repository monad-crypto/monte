//! Nonces for a signer that is the only sender on its account.
//!
//! The sequence is fetched from the chain once and then advanced locally. An
//! RPC node's pending count cannot replace it: on Monad each node has its own
//! transaction pool, so behind a load-balanced endpoint the count often omits a
//! transaction this signer broadcast moments earlier.
//!
//! A nonce that was allocated but never reached the chain is released and
//! reused before any new one: later sends may already be live above it, and
//! refetching would hand those live nonces out a second time. Only a node's
//! nonce error invalidates the whole sequence.

use super::EvmError;
use super::rpc::JsonRpc;
use serde_json::json;
use std::collections::BTreeSet;

/// The account's next nonce, refusing an account with any transaction still
/// pending. Every venue checks this at startup: a transaction a previous run
/// left pending can still land after this run starts, placing an order nothing
/// here knows of, after the startup cancels have already looked.
pub(crate) fn next_nonce_none_pending(
    rpc: &JsonRpc,
    owner: &str,
    venue: &str,
) -> Result<u64, EvmError> {
    let next = rpc.hex_u64("eth_getTransactionCount", json!([owner, "pending"]))?;
    if next != rpc.hex_u64("eth_getTransactionCount", json!([owner, "latest"]))? {
        return Err(EvmError::new(format!(
            "{venue} account has pending transactions; reconcile them before starting"
        )));
    }
    Ok(next)
}

#[derive(Debug, Default)]
pub(crate) struct NonceSequence {
    next: Option<u64>,
    free: BTreeSet<u64>,
}

impl NonceSequence {
    /// A sequence whose next nonce is already known.
    pub(crate) fn starting_at(next: u64) -> Self {
        Self {
            next: Some(next),
            free: BTreeSet::new(),
        }
    }

    /// The lowest released nonce, else the next in sequence, fetching the
    /// sequence's start from the chain when it is not known.
    pub(crate) fn allocate<E>(&mut self, fetch: impl FnOnce() -> Result<u64, E>) -> Result<u64, E> {
        if let Some(nonce) = self.free.pop_first() {
            return Ok(nonce);
        }
        let nonce = match self.next {
            Some(nonce) => nonce,
            None => fetch()?,
        };
        self.next = Some(nonce + 1);
        Ok(nonce)
    }

    /// Hand back a nonce whose transaction never reached the chain.
    pub(crate) fn release(&mut self, nonce: u64) {
        self.free.insert(nonce);
    }

    /// Forget the sequence after a nonce error; the next allocation refetches.
    pub(crate) fn reset(&mut self) {
        self.next = None;
        self.free.clear();
    }

    /// One past the highest nonce this sequence has issued, if it has started.
    /// The chain's confirmed count can never exceed it unless another sender
    /// used the account.
    pub(crate) fn issued_end(&self) -> Option<u64> {
        self.next
    }
}

/// Whether a node rejected a transaction for its nonce.
pub(crate) fn is_nonce_error(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    message.contains("nonce too low")
        || message.contains("nonce too high")
        || message.contains("invalid nonce")
        || message.contains("incorrect nonce")
        || message.contains("nonce has already been used")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn send_error(message: &str) -> String {
        // The shape `post_json_rpc` produces for a node-reported send failure.
        format!("rpc eth_sendRawTransactionSync returned error -32000: {message}")
    }

    /// A false negative here reuses a nonce the chain has moved past; a false
    /// positive throws away a sequence that was still good.
    #[test]
    fn nonce_error_detector_matches_common_rpc_nonce_errors() {
        for message in [
            "nonce too low",
            "nonce too high",
            "invalid nonce",
            "incorrect nonce",
            "nonce has already been used",
            "Nonce Too Low: next nonce 42, tx nonce 41",
        ] {
            assert!(is_nonce_error(&send_error(message)), "{message}");
        }
        for message in [
            "execution reverted",
            "insufficient funds for gas * price + value",
            "already known",
        ] {
            assert!(!is_nonce_error(&send_error(message)), "{message}");
        }
    }
}
