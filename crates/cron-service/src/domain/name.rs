//! The names of schedules and tenants.
//!
//! People choose these names, and they become part of URLs, of keys in the
//! store and of log lines. A [`Name`] can only have characters that are safe in
//! all of them, so no other code has to check or escape one.

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

const MAX_LENGTH: usize = 64;

/// The name of a schedule or a tenant.
///
/// The allowed characters are safe in a URL path and in a storage key, and
/// leave out `~`, which separates the parts of a storage key. `.` and `..` are
/// refused because HTTP clients take them for steps in a path.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Name(String);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error(
    "must be 1 to {MAX_LENGTH} letters, digits, hyphens, underscores or periods, and not \".\" or \"..\""
)]
pub struct InvalidName;

impl Name {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Name {
    type Error = InvalidName;

    fn try_from(text: String) -> Result<Self, InvalidName> {
        let allowed = |byte: u8| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte);
        let is_path_step = text == "." || text == "..";
        if (1..=MAX_LENGTH).contains(&text.len()) && text.bytes().all(allowed) && !is_path_step {
            Ok(Self(text))
        } else {
            Err(InvalidName)
        }
    }
}

impl TryFrom<&str> for Name {
    type Error = InvalidName;

    fn try_from(text: &str) -> Result<Self, InvalidName> {
        text.to_owned().try_into()
    }
}

impl From<Name> for String {
    fn from(name: Name) -> Self {
        name.0
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_only_the_allowed_characters_and_lengths() {
        for text in ["a", "Send-invoice_42.v1", &"x".repeat(64)] {
            assert!(Name::try_from(text).is_ok(), "{text}");
        }
        for text in ["", ".", "..", "a b", "a#b", "a/b", "é", &"x".repeat(65)] {
            assert_eq!(Name::try_from(text), Err(InvalidName), "{text}");
        }
    }
}
