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

pub fn hash_hex(hash: &[u8; 32]) -> String {
    hex_data(hash)
}
