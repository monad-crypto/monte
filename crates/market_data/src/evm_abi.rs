//! Hex and ABI-word decoding the EVM log venues (Drake, Kuru, Perpl) share.
//! The hex and word parsing is `algo_mm_venues::evm`, the same code order
//! entry uses; what remains here is recording-only.
//!
//! Integer word decoders stay with each venue: they differ on purpose, for
//! example Perpl saturates caller-chosen fields rather than halting recording.

pub(crate) use algo_mm_venues::evm::abi::abi_words;
pub(crate) use algo_mm_venues::evm::hex::{
    address_hex, hash_hex, parse_address, parse_hash32, parse_hex_bytes,
};
use anyhow::{Context, Result, bail};
use num_bigint::BigUint;

/// ABI return word `index` as a `u128`, refusing one that does not fit rather
/// than truncating it.
pub(crate) fn word_u128(data: &[u8], index: usize) -> Result<u128> {
    let word = data
        .get(index * 32..index * 32 + 32)
        .with_context(|| format!("ABI data has no word {index}"))?;
    algo_mm_venues::evm::abi::word_to_u128(word)
        .with_context(|| format!("ABI word {index} exceeds u128"))
}

pub(crate) fn ensure_words(words: &[Vec<u8>], expected: usize, label: &str) -> Result<()> {
    if words.len() < expected {
        bail!(
            "{label} expected at least {expected} ABI words, got {}",
            words.len()
        );
    }
    Ok(())
}

pub(crate) fn word_to_biguint(word: &[u8]) -> Result<BigUint> {
    if word.len() != 32 {
        bail!("expected 32-byte word, got {}", word.len());
    }
    Ok(BigUint::from_bytes_be(word))
}

pub(crate) fn pow10_biguint(exponent: u32) -> BigUint {
    BigUint::from(10u32).pow(exponent)
}

/// Whether a row at `timestamp_ns` falls inside `[WRITE_START_NS, WRITE_END_NS)`.
pub(crate) fn should_write_timestamp(
    timestamp_ns: i64,
    write_start_ns: Option<i64>,
    write_end_ns: Option<i64>,
) -> bool {
    if let Some(write_start_ns) = write_start_ns {
        if timestamp_ns < write_start_ns {
            return false;
        }
    }
    if let Some(write_end_ns) = write_end_ns {
        if timestamp_ns >= write_end_ns {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn abi_words_split_data_into_32_byte_words() {
        let words = abi_words(&format!("0x{}{}", "00".repeat(31) + "07", "ff".repeat(32))).unwrap();
        assert_eq!(words.len(), 2);
        assert_eq!(word_to_biguint(&words[0]).unwrap(), BigUint::from(7u32));
        assert!(abi_words("0x00").is_err());
        assert!(ensure_words(&words, 3, "Test").is_err());
    }

    #[test]
    fn hex_round_trips_and_checks_length() {
        let address = parse_address(&format!("0x{}", "ab".repeat(20))).unwrap();
        assert_eq!(address_hex(&address), format!("0x{}", "ab".repeat(20)));
        assert!(parse_hash32("0xabcd").is_err());
    }

    #[test]
    fn write_window_is_half_open() {
        assert!(should_write_timestamp(10, Some(10), Some(20)));
        assert!(!should_write_timestamp(20, Some(10), Some(20)));
        assert!(!should_write_timestamp(9, Some(10), None));
    }
}
