use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum KvError {
    /// The item was not in the state the condition required. Nothing was
    /// written.
    #[error("the item has changed since it was read")]
    Conflict,

    /// The store did not give a usable answer. If the operation was a write,
    /// it may or may not have been applied.
    #[error("the store is unavailable: {0}")]
    Unavailable(String),

    /// The request breaks a rule of the interface or the table's schema.
    /// Retrying cannot help.
    #[error("invalid request: {0}")]
    Invalid(String),
}
