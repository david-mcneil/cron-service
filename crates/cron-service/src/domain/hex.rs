//! Reads 32 bytes that are written as hexadecimal digits.
//!
//! Operators give the hashes of API keys and the signing keys to the service in
//! this form.

/// The bytes that 64 hexadecimal digits stand for, or `None` if the text is
/// anything else.
pub fn parse_32_bytes(text: &str) -> Option<[u8; 32]> {
    let digits = text.as_bytes();
    let mut bytes = [0; 32];
    if digits.len() != 2 * bytes.len() {
        return None;
    }
    for (byte, pair) in bytes.iter_mut().zip(digits.as_chunks::<2>().0) {
        for &digit in pair {
            *byte = *byte << 4 | char::from(digit).to_digit(16)? as u8;
        }
    }
    Some(bytes)
}
