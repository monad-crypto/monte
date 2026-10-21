//! Solidity ABI words, selectors, and call data.

use super::EvmError;
use sha3::{Digest, Keccak256};

pub type Word = [u8; 32];

/// `keccak256` of a signature: an event topic, or a selector's source.
pub fn keccak_signature(signature: &str) -> Word {
    Keccak256::digest(signature.as_bytes()).into()
}

pub fn function_selector(signature: &str) -> [u8; 4] {
    let hash = keccak_signature(signature);
    [hash[0], hash[1], hash[2], hash[3]]
}

pub fn event_topic_hex(signature: &str) -> String {
    super::hex::hex_data(keccak_signature(signature))
}

/// A selector as the hex head of call data.
pub fn function_selector_hex(signature: &str) -> String {
    super::hex::hex_data(function_selector(signature))
}

pub fn uint_word(value: u128) -> Word {
    let mut word = [0; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

/// A signed integer as a two's-complement `int256` word.
pub fn int_word(value: i128) -> Word {
    let mut word = if value < 0 { [0xff; 32] } else { [0; 32] };
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

/// An address left-padded to a word.
pub fn address_word(address: &[u8; 20]) -> Word {
    let mut word = [0; 32];
    word[12..].copy_from_slice(address);
    word
}

pub fn push_word_u128(output: &mut Vec<u8>, value: u128) {
    output.extend_from_slice(&uint_word(value));
}

pub fn push_word_bool(output: &mut Vec<u8>, value: bool) {
    push_word_u128(output, u128::from(value));
}

/// Call data: the selector for `signature` followed by `words`.
pub fn encode_call(signature: &str, words: &[Word]) -> Vec<u8> {
    let mut output = function_selector(signature).to_vec();
    for word in words {
        output.extend_from_slice(word);
    }
    output
}

/// Hex ABI data, such as a log's `data`, as owned 32-byte words.
pub fn abi_words(data: &str) -> Result<Vec<Vec<u8>>, EvmError> {
    let bytes = super::hex::decode_hex_data(data)?;
    Ok(abi_words_from_bytes(&bytes)?
        .into_iter()
        .map(<[u8]>::to_vec)
        .collect())
}

pub fn abi_words_from_bytes(data: &[u8]) -> Result<Vec<&[u8]>, EvmError> {
    if !data.len().is_multiple_of(32) {
        return Err(EvmError::new(format!(
            "ABI data length must be a multiple of 32, got {}",
            data.len()
        )));
    }
    Ok(data.chunks_exact(32).collect())
}

pub fn word_to_u64(word: &[u8]) -> Option<u64> {
    if word.len() != 32 || word[..24].iter().any(|byte| *byte != 0) {
        return None;
    }
    Some(u64::from_be_bytes(word[24..].try_into().unwrap()))
}

pub fn word_to_u128(word: &[u8]) -> Option<u128> {
    if word.len() != 32 || word[..16].iter().any(|byte| *byte != 0) {
        return None;
    }
    Some(u128::from_be_bytes(word[16..].try_into().unwrap()))
}
