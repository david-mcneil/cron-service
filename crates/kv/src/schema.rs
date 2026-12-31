//! Describes a table, and checks that calls to it would work on every supported
//! store.
//!
//! Each store has limits of its own, for example for the length of a key or the
//! size of a number. The strictest of them apply here to all, so that the data
//! can move from one store to another.

use std::collections::BTreeMap;

use crate::{Attributes, Changes, IndexQuery, Key, KvError, Value, ValueType};

/// The smallest item limit among the supported stores (DynamoDB's).
const MAX_ITEM_BYTES: usize = 400 * 1024;
/// Cosmos DB's limit on an item id, which holds the sort key.
const MAX_KEY_BYTES: usize = 1023;
/// DynamoDB's limit on an index sort key.
const MAX_INDEXED_STRING_BYTES: usize = 1024;
/// Cosmos DB may hold numbers as 64-bit floats, which are exact up to 2^53.
pub const MAX_INTEGER: i64 = 1 << 53;

/// Describes a table, and checks requests against rules that hold on every
/// supported store. Stores call the checks before doing anything else, so a
/// request that works on one store is accepted by all of them.
#[derive(Debug, Clone)]
pub struct TableSchema {
    pub name: String,
    /// Every attribute an item may have. One type per name keeps items ready
    /// to be indexed later, since an index requires a single type.
    pub attributes: BTreeMap<String, ValueType>,
    pub indexes: Vec<IndexSchema>,
    /// The integer attribute holding an item's expiry time, in seconds since
    /// the Unix epoch.
    pub expiry_attribute: Option<String>,
}

/// A sparse index: it holds exactly the items that have both attributes.
#[derive(Debug, Clone)]
pub struct IndexSchema {
    pub name: String,
    pub partition_attribute: String,
    pub sort_attribute: String,
    /// Other attributes that the entries of the index carry, so that a query can
    /// return them without reading the items.
    pub included_attributes: Vec<String>,
}

impl TableSchema {
    /// The index that a query names. A name that the schema does not have is an
    /// error of the caller.
    pub fn index(&self, name: &str) -> Result<&IndexSchema, KvError> {
        self.indexes
            .iter()
            .find(|index| index.name == name)
            .ok_or_else(|| invalid(format!("there is no index named {name:?}")))
    }

    /// Checks that every supported store can keep an item under this key.
    pub fn check_key(&self, key: &Key) -> Result<(), KvError> {
        check_partition_key(&key.partition)?;
        check_key_part("sort key", &key.sort, "")
    }

    /// Checks that every supported store can keep an item like this: its key,
    /// its size and the type of each attribute.
    pub fn check_put(&self, key: &Key, attributes: &Attributes) -> Result<(), KvError> {
        self.check_key(key)?;
        let mut size = key.partition.len() + key.sort.len();
        for (name, value) in attributes {
            self.check_attribute(name, value)?;
            size += name.len()
                + match value {
                    Value::String(text) => text.len(),
                    Value::Integer(_) => size_of::<i64>(),
                };
        }
        if size > MAX_ITEM_BYTES {
            return Err(invalid(format!(
                "the item is {size} bytes and the limit is {MAX_ITEM_BYTES}"
            )));
        }
        Ok(())
    }

    /// Cannot check the size of the item that results, since that depends on
    /// what is stored. The store has to.
    pub fn check_update(&self, key: &Key, changes: &Changes) -> Result<(), KvError> {
        self.check_key(key)?;
        for (name, value) in changes {
            match value {
                Some(value) => self.check_attribute(name, value)?,
                None => {
                    self.declared_type(name)?;
                }
            }
        }
        Ok(())
    }

    /// Checks that every supported store can answer a query, and returns the
    /// index that it is about.
    pub fn check_index_query(&self, query: &IndexQuery) -> Result<&IndexSchema, KvError> {
        let index = self.index(&query.index)?;
        self.check_attribute(&index.partition_attribute, &query.partition)?;
        self.check_attribute(&index.sort_attribute, &query.up_to)?;
        check_limit(query.limit)?;
        Ok(index)
    }

    fn declared_type(&self, name: &str) -> Result<ValueType, KvError> {
        self.attributes
            .get(name)
            .copied()
            .ok_or_else(|| invalid(format!("attribute {name:?} is not in the schema")))
    }

    fn check_attribute(&self, name: &str, value: &Value) -> Result<(), KvError> {
        let declared = self.declared_type(name)?;
        if declared != value.value_type() {
            return Err(invalid(format!("attribute {name:?} must be {declared:?}")));
        }
        match value {
            Value::Integer(number) if !(-MAX_INTEGER..=MAX_INTEGER).contains(number) => {
                Err(invalid(format!("attribute {name:?} is beyond 2^53")))
            }
            Value::String(text) if self.is_indexed(name) => check_sortable(name, text),
            _ => Ok(()),
        }
    }

    fn is_indexed(&self, attribute: &str) -> bool {
        self.indexes.iter().any(|index| {
            index.partition_attribute == attribute || index.sort_attribute == attribute
        })
    }
}

/// Checks a query's limit. Zero is an error on some stores and "no limit" on
/// others.
pub(crate) fn check_limit(limit: usize) -> Result<(), KvError> {
    if (1..=1000).contains(&limit) {
        Ok(())
    } else {
        Err(invalid("the limit must be between 1 and 1000".to_owned()))
    }
}

impl crate::PartitionQuery {
    /// For store implementations.
    pub fn check(&self) -> Result<(), KvError> {
        check_partition_key(&self.partition)?;
        check_limit(self.limit)
    }
}

/// Allows what a URL can contain without encoding, so that no client library
/// or console shows or sends a key in another form.
fn check_partition_key(text: &str) -> Result<(), KvError> {
    check_key_part("partition key", text, "-._~")
}

/// Allows letters, digits and what is in `others`. The sort key gets nothing
/// else, because Cosmos DB advises that for the ID of an item, which holds it.
/// ASCII also sorts the same by UTF-8 bytes and by UTF-16 code units, and stores
/// use both.
fn check_key_part(what: &str, text: &str, others: &str) -> Result<(), KvError> {
    if text.is_empty() || text.len() > MAX_KEY_BYTES {
        return Err(invalid(format!(
            "the {what} must be 1 to {MAX_KEY_BYTES} bytes long"
        )));
    }
    let is_allowed = |c: char| c.is_ascii_alphanumeric() || others.contains(c);
    if !text.chars().all(is_allowed) {
        return Err(invalid(format!(
            "the {what} may contain only ASCII letters and digits{}{others}",
            if others.is_empty() { "" } else { " and " }
        )));
    }
    Ok(())
}

fn check_sortable(name: &str, text: &str) -> Result<(), KvError> {
    if text.is_empty() || text.len() > MAX_INDEXED_STRING_BYTES || !is_printable_ascii(text) {
        return Err(invalid(format!(
            "indexed attribute {name:?} must be 1 to {MAX_INDEXED_STRING_BYTES} bytes of printable ASCII"
        )));
    }
    Ok(())
}

fn is_printable_ascii(text: &str) -> bool {
    text.bytes().all(|byte| (b' '..=b'~').contains(&byte))
}

fn invalid(message: String) -> KvError {
    KvError::Invalid(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> TableSchema {
        TableSchema {
            name: "test".into(),
            attributes: BTreeMap::from([
                ("group".into(), ValueType::String),
                ("rank".into(), ValueType::Integer),
                ("note".into(), ValueType::String),
            ]),
            indexes: vec![IndexSchema {
                name: "by-rank".into(),
                partition_attribute: "group".into(),
                sort_attribute: "rank".into(),
                included_attributes: Vec::new(),
            }],
            expiry_attribute: None,
        }
    }

    fn put(name: &str, value: impl Into<Value>) -> Result<(), KvError> {
        let attributes = Attributes::from([(name.to_owned(), value.into())]);
        schema().check_put(&Key::new("p", "s"), &attributes)
    }

    #[test]
    fn accepts_declared_attributes() {
        assert_eq!(put("group", "a"), Ok(()));
        assert_eq!(put("rank", 5), Ok(()));
        assert_eq!(put("note", "naïve"), Ok(()));
    }

    #[test]
    fn rejects_undeclared_attributes_and_wrong_types() {
        assert!(put("color", "red").is_err());
        assert!(put("rank", "5").is_err());
    }

    #[test]
    fn rejects_integers_that_a_float_cannot_hold() {
        assert_eq!(put("rank", MAX_INTEGER), Ok(()));
        assert!(put("rank", MAX_INTEGER + 1).is_err());
        assert!(put("rank", i64::MIN).is_err());
    }

    #[test]
    fn restricts_strings_only_where_they_are_indexed() {
        assert!(put("group", "naïve").is_err());
        assert!(put("group", "").is_err());
        assert!(put("group", "a".repeat(MAX_INDEXED_STRING_BYTES + 1)).is_err());
        assert_eq!(
            put("note", "a".repeat(MAX_INDEXED_STRING_BYTES + 1)),
            Ok(())
        );
    }

    #[test]
    fn rejects_oversized_items() {
        assert_eq!(put("note", "a".repeat(MAX_ITEM_BYTES - 100)), Ok(()));
        assert!(put("note", "a".repeat(MAX_ITEM_BYTES)).is_err());
    }

    #[test]
    fn rejects_keys_that_are_not_portable() {
        let check = |partition: &str, sort: &str| schema().check_key(&Key::new(partition, sort));
        assert_eq!(check("tenant~a-1_b.c", "state01"), Ok(()));
        for character in ["#", "/", "\\", "?", "%", " ", "\n", "é"] {
            assert!(check(&format!("a{character}b"), "s").is_err());
            assert!(check("p", &format!("a{character}b")).is_err());
        }
        assert!(check("p", "a-b").is_err());
        assert!(check("", "s").is_err());
        assert!(check("p", "").is_err());
        assert!(check(&"p".repeat(MAX_KEY_BYTES + 1), "s").is_err());
    }

    #[test]
    fn checks_index_queries() {
        let query = |index: &str, partition: Value, up_to: Value, limit| {
            schema()
                .check_index_query(&IndexQuery {
                    index: index.into(),
                    partition,
                    up_to,
                    limit,
                    cursor: None,
                })
                .map(|_| ())
        };
        assert_eq!(query("by-rank", "a".into(), 1.into(), 10), Ok(()));
        assert!(query("other", "a".into(), 1.into(), 10).is_err());
        assert!(query("by-rank", 1.into(), 1.into(), 10).is_err());
        assert!(query("by-rank", "a".into(), "1".into(), 10).is_err());
        assert!(query("by-rank", "a".into(), 1.into(), 0).is_err());
    }
}
