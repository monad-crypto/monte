//! Hex and ABI-word decoding the EVM log venues (Drake, Kuru, Perpl) share.
//!
//! Integer word decoders stay with each venue: they differ on purpose, for
//! example Perpl saturates caller-chosen fields rather than halting capture.

use anyhow::{Context, Result, bail};
use num_bigint::BigUint;

pub(crate) fn parse_address(value: &str) -> Result<[u8; 20]> {
    parse_hex_bytes::<20>(value)
}

pub(crate) fn parse_hash32(value: &str) -> Result<[u8; 32]> {
    parse_hex_bytes::<32>(value)
}

pub(crate) fn parse_hex_bytes<const N: usize>(value: &str) -> Result<[u8; N]> {
    let bytes = hex::decode(value.trim_start_matches("0x"))
        .with_context(|| format!("invalid hex {value}"))?;
    if bytes.len() != N {
        bail!("expected {N} bytes, got {} for {value}", bytes.len());
    }
    let mut out = [0u8; N];
    out.copy_from_slice(&bytes);
    Ok(out)
}

pub(crate) fn address_hex(address: &[u8; 20]) -> String {
    format!("0x{}", hex::encode(address))
}

pub(crate) fn hash_hex(hash: &[u8; 32]) -> String {
    format!("0x{}", hex::encode(hash))
}

/// A log's `data` as its 32-byte ABI words.
pub(crate) fn abi_words(data: &str) -> Result<Vec<Vec<u8>>> {
    let bytes = hex::decode(data.trim_start_matches("0x"))
        .with_context(|| format!("invalid ABI hex {data}"))?;
    if bytes.len() % 32 != 0 {
        bail!("ABI payload length {} is not a multiple of 32", bytes.len());
    }
    Ok(bytes.chunks(32).map(|chunk| chunk.to_vec()).collect())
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
