//! Hex quantities, data, and addresses as JSON-RPC carries them.

use super::EvmError;

/// The digits after an optional `0x`/`0X` prefix.
pub(crate) fn hex_body(value: &str) -> &str {
    value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value)
}

pub(crate) fn parse_hex_u64(value: &str) -> Result<u64, EvmError> {
    u64::from_str_radix(hex_body(value), 16)
        .map_err(|error| EvmError::new(format!("invalid hex u64 {value}: {error}")))
}

pub(crate) fn parse_hex_u128(value: &str) -> Result<u128, EvmError> {
    u128::from_str_radix(hex_body(value), 16)
        .map_err(|error| EvmError::new(format!("invalid hex u128 {value}: {error}")))
}

pub(crate) fn decode_hex_data(value: &str) -> Result<Vec<u8>, EvmError> {
    let body = hex_body(value);
    if !body.len().is_multiple_of(2) {
        return Err(EvmError::new(format!(
            "hex data must have an even number of digits: {value}"
        )));
    }
    hex::decode(body).map_err(|error| EvmError::new(format!("invalid hex data: {error}")))
}

pub(crate) fn hex_data(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(bytes))
}

pub(crate) fn parse_evm_address(field: &str, value: &str) -> Result<[u8; 20], EvmError> {
    let bytes = decode_hex_data(value)?;
    <[u8; 20]>::try_from(bytes.as_slice()).map_err(|_| {
        EvmError::new(format!(
            "{field} must be a 20-byte EVM address, got {} bytes",
            bytes.len()
        ))
    })
}
