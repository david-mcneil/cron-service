use kv::{Key, KvError};
use thiserror::Error;

/// Why the table could not be read or written. The rest of the service sees
/// only these errors, and not those of the key-value store below.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RepositoryError {
    /// Something else has changed the item since it was read. Nothing was
    /// written.
    #[error("the item has changed since it was read")]
    Conflict,
    /// There was no usable answer. A write may or may not have happened.
    #[error("the store is unavailable: {0}")]
    Unavailable(String),
    /// This is a bug, or the table is not the one that the service needs.
    /// Repeating the call cannot help.
    #[error("invalid request: {0}")]
    Invalid(String),
    /// The stored data is damaged, or was written by a newer release. This
    /// release never writes to such an item.
    #[error("the stored item {key:?} cannot be read: {reason}")]
    Unreadable { key: Key, reason: String },
}

impl From<KvError> for RepositoryError {
    fn from(error: KvError) -> Self {
        match error {
            KvError::Conflict => Self::Conflict,
            KvError::Unavailable(reason) => Self::Unavailable(reason),
            KvError::Invalid(reason) => Self::Invalid(reason),
        }
    }
}
