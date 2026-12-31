//! What a store holds: items, each with a key, some attributes and a version.
//!
//! The types allow only what all supported stores can keep in the same way.
//! That is why there are no fractions, nested values or nulls.

use std::collections::BTreeMap;

/// The address of an item.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Key {
    /// ASCII letters, digits and `-._~`.
    pub partition: String,
    /// ASCII letters and digits. Compared byte by byte. Pad numbers to a fixed width, or "10" sorts
    /// before "9".
    pub sort: String,
}

impl Key {
    pub fn new(partition: impl Into<String>, sort: impl Into<String>) -> Self {
        Self {
            partition: partition.into(),
            sort: sort.into(),
        }
    }
}

/// An attribute's value. There is no null: an absent value is an absent
/// attribute, because stores disagree on whether a null is indexed.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Value {
    String(String),
    Integer(i64),
}

impl Value {
    /// The type that a schema has to name for an attribute with this value.
    pub fn value_type(&self) -> ValueType {
        match self {
            Value::String(_) => ValueType::String,
            Value::Integer(_) => ValueType::Integer,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(value) => Some(value),
            Value::Integer(_) => None,
        }
    }

    pub fn as_integer(&self) -> Option<i64> {
        match self {
            Value::Integer(value) => Some(*value),
            Value::String(_) => None,
        }
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Value::String(value.to_owned())
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Value::String(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Value::Integer(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueType {
    String,
    Integer,
}

pub type Attributes = BTreeMap<String, Value>;

/// New values for some of an item's attributes. `None` removes an attribute.
pub type Changes = BTreeMap<String, Option<Value>>;

/// Identifies one write of one item. Callers only pass it back to the store:
/// some stores assign versions themselves, so its content means nothing here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Version(String);

impl Version {
    /// For store implementations.
    pub fn new(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    /// For store implementations.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredItem {
    pub key: Key,
    pub attributes: Attributes,
    pub version: Version,
}
