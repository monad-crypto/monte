//! Hex quantities, data, and addresses as JSON-RPC carries them.

use super::EvmError;

/// The digits after an optional `0x`/`0X` prefix.
pub fn hex_body(value: &str) -> &str {
    value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value)
}

pub fn parse_hex_u64(value: &str) -> Result<u64, EvmError> {
    u64::from_str_radix(hex_body(value), 16)
        .map_err(|error| EvmError::new(format!("invalid hex u64 {value}: {error}")))
}

pub fn parse_hex_u128(value: &str) -> Result<u128, EvmError> {
    u128::from_str_radix(hex_body(value), 16)
        .map_err(|error| EvmError::new(format!("invalid hex u128 {value}: {error}")))
}

pub fn decode_hex_data(value: &str) -> Result<Vec<u8>, EvmError> {
    let body = hex_body(value);
    if !body.len().is_multiple_of(2) {
        return Err(EvmError::new(format!(
            "hex data must have an even number of digits: {value}"
        )));
    }
    hex::decode(body).map_err(|error| EvmError::new(format!("invalid hex data: {error}")))
}

pub fn hex_data(bytes: impl AsRef<[u8]>) -> String {
    format!("0x{}", hex::encode(bytes))
}

/// Exactly `N` bytes of hex, such as an address (20) or a hash or topic (32).
pub fn parse_hex_bytes<const N: usize>(value: &str) -> Result<[u8; N], EvmError> {
    let bytes = decode_hex_data(value)?;
    <[u8; N]>::try_from(bytes.as_slice()).map_err(|_| {
        EvmError::new(format!(
            "expected {N} bytes, got {} for {value}",
            bytes.len()
        ))
    })
}

pub fn parse_address(value: &str) -> Result<[u8; 20], EvmError> {
    parse_hex_bytes::<20>(value)
}

pub fn parse_hash32(value: &str) -> Result<[u8; 32], EvmError> {
    parse_hex_bytes::<32>(value)
}

pub fn parse_evm_address(field: &str, value: &str) -> Result<[u8; 20], EvmError> {
    let bytes = decode_hex_data(value)?;
    <[u8; 20]>::try_from(bytes.as_slice()).map_err(|_| {
        EvmError::new(format!(
            "{field} must be a 20-byte EVM address, got {} bytes",
            bytes.len()
        ))
    })
}

/// A `0x`-prefixed, nonzero 20-byte address, as configured contract addresses
/// must be: a missing prefix or the zero account is a config error, not a
/// value to act on.
pub fn parse_contract_address(value: &str) -> Result<[u8; 20], EvmError> {
    if !value.starts_with("0x") {
        return Err(EvmError::new("address needs 0x prefix"));
    }
    let address = parse_address(value)?;
    if address.iter().all(|b| *b == 0) {
        return Err(EvmError::new("expected nonzero 20-byte address"));
    }
    Ok(address)
}

pub fn address_hex(address: &[u8; 20]) -> String {
    hex_data(address)
}

/// An address in EIP-55 mixed-case checksum form, as wallets display it.
pub fn checksum_address_hex(address: &[u8; 20]) -> String {
    use sha3::{Digest, Keccak256};
    let lower = hex::encode(address);
    let hash = Keccak256::digest(lower.as_bytes());
    let mut output = String::with_capacity(42);
    output.push_str("0x");
    for (index, digit) in lower.chars().enumerate() {
        let nibble = (hash[index / 2] >> if index % 2 == 0 { 4 } else { 0 }) & 0x0f;
        output.push(if nibble >= 8 {
            digit.to_ascii_uppercase()
        } else {
            digit
        });
    }
    output
}

pub fn hash_hex(hash: &[u8; 32]) -> String {
    hex_data(hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_address_matches_eip55_vectors() {
        for expected in [
            "0x5aAeb6053F3E94C9b9A09f33669435E7Ef1BeAed",
            "0xfB6916095ca1df60bB79Ce92cE3Ea74c37c5d359",
            "0xdbF03B407c01E7cD3CBea99509d93f8DDDC8C6FB",
            "0xD1220A0cf47c7B9Be7A2E6BA89F429762e7b9aDb",
        ] {
            let address = parse_address(expected).unwrap();
            assert_eq!(checksum_address_hex(&address), expected);
        }
    }
}
