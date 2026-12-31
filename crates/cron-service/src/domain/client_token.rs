//! The token that a caller can send with a call that creates a schedule.
//!
//! A caller that got no answer repeats the call with the same token. The service
//! can then tell a repeat from a second call that happens to use the same name.

use serde::{Deserialize, Serialize};
use thiserror::Error;

const MAX_TOKEN_LENGTH: usize = 64;

/// Identifies one create call of a tenant.
///
/// A token from the store is not checked again, so that a stricter rule for new
/// ones could not make a schedule unreadable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClientToken(String);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("must be 1 to {MAX_TOKEN_LENGTH} letters, digits, hyphens or underscores")]
pub struct InvalidClientToken;

impl TryFrom<String> for ClientToken {
    type Error = InvalidClientToken;

    fn try_from(text: String) -> Result<Self, InvalidClientToken> {
        let allowed = |byte: u8| byte.is_ascii_alphanumeric() || b"-_".contains(&byte);
        if (1..=MAX_TOKEN_LENGTH).contains(&text.len()) && text.bytes().all(allowed) {
            Ok(Self(text))
        } else {
            Err(InvalidClientToken)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_client_token_has_a_limited_length_and_plain_characters() {
        for text in ["a", "Order-42_b", &"x".repeat(64)] {
            assert!(ClientToken::try_from(text.to_owned()).is_ok(), "{text}");
        }
        for text in ["", "a b", "a.b", "é", &"x".repeat(65)] {
            let token = ClientToken::try_from(text.to_owned());
            assert_eq!(token, Err(InvalidClientToken), "{text}");
        }
    }

    #[test]
    fn a_stored_token_is_read_whatever_the_rule_is_now() {
        let long = "x".repeat(65);
        let read: ClientToken = serde_json::from_str(&format!("\"{long}\"")).unwrap();
        assert_eq!(read, ClientToken(long));
    }
}
