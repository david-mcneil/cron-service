//! API keys, which tell the service which tenant a call comes from.
//!
//! A key is only ever kept as a hash, so somebody who can read the store or the
//! configuration does not get a key that works.

use std::fmt;

use sha2::{Digest, Sha256};
use thiserror::Error;

use super::{Name, Timestamp};

/// Gives whoever has the key access to one tenant's schedules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApiKey {
    pub hash: KeyHash,
    pub tenant: Name,
    pub created_at: Timestamp,
}

/// The SHA-256 hash of an API key. Only this is stored, so somebody who reads
/// the table or the configuration cannot use the key.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct KeyHash([u8; 32]);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("must be 64 hexadecimal digits")]
pub struct InvalidHash;

impl KeyHash {
    /// Hashes an API key, or the code that registers a target, to store it or
    /// to compare it with what is stored.
    pub fn of(key: &str) -> Self {
        Self(Sha256::digest(key).into())
    }

    /// The first of its hexadecimal digits. It divides keys evenly into 16
    /// parts.
    pub fn first_digit(&self) -> u8 {
        self.0[0] >> 4
    }
}

impl TryFrom<&str> for KeyHash {
    type Error = InvalidHash;

    fn try_from(text: &str) -> Result<Self, InvalidHash> {
        // The parser below would also take a sign.
        if text.len() != 64 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(InvalidHash);
        }
        let mut hash = [0; 32];
        for (index, byte) in hash.iter_mut().enumerate() {
            let digits = &text[index * 2..index * 2 + 2];
            *byte = u8::from_str_radix(digits, 16).map_err(|_| InvalidHash)?;
        }
        Ok(Self(hash))
    }
}

impl fmt::Display for KeyHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for KeyHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hash_has_one_written_form() {
        let text = "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";
        let hash = KeyHash::of("secret");
        assert_eq!(hash.to_string(), text);
        assert_eq!(KeyHash::try_from(text), Ok(hash));
        assert_eq!(KeyHash::try_from(text.to_uppercase().as_str()), Ok(hash));
        assert_eq!(hash.first_digit(), 2);
    }

    #[test]
    fn anything_else_is_refused() {
        for text in ["", "ab", &"g".repeat(64), &"+a".repeat(32), &"é".repeat(32)] {
            assert_eq!(KeyHash::try_from(text), Err(InvalidHash), "{text}");
        }
        assert_eq!(KeyHash::try_from("a".repeat(65).as_str()), Err(InvalidHash));
    }
}
