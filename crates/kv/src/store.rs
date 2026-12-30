//! The interface that every store implements, and what goes in and out of it.
//!
//! The service reads and writes its data only through this. It has few
//! functions, because it is limited to what all supported stores can do.

use async_trait::async_trait;

use crate::{Attributes, Changes, Key, KvError, StoredItem, Value, Version};

/// What must be true of the stored item for a write to happen.
///
/// There is no unconditional write, so a writer cannot silently overwrite a
/// change it has not seen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Condition {
    /// No item has this key.
    Absent,
    /// The item has not been written since this version was read.
    Unchanged(Version),
}

/// Where a query stopped. For a partition query, its content belongs to the
/// store. For an index query, it is always a position in the index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor(String);

impl Cursor {
    /// For store implementations.
    pub fn new(token: impl Into<String>) -> Self {
        Self(token.into())
    }

    /// For store implementations.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// A position in an index, which takes the sort value and, as many items
    /// can share one, the item's key. A query continues after it, whether or
    /// not the index has an entry there. The sort value must not be above the
    /// query's `up_to`.
    pub fn in_index(sort: &str, key: &Key) -> Self {
        Self(format!("{}\n{}\n{sort}", key.partition, key.sort))
    }

    /// The opposite of [`Cursor::in_index`].
    pub fn index_position(&self) -> Result<(&str, Key), KvError> {
        let mut parts = self.0.splitn(3, '\n');
        match (parts.next(), parts.next(), parts.next()) {
            (Some(partition), Some(key), Some(sort)) => Ok((sort, Key::new(partition, key))),
            _ => Err(KvError::Invalid(
                "the cursor is not from an index query".to_owned(),
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PartitionQuery {
    pub partition: String,
    pub limit: usize,
    /// The cursor of the previous page, or `None` to start at the beginning.
    pub cursor: Option<Cursor>,
}

#[derive(Debug, Clone)]
pub struct Page {
    pub items: Vec<StoredItem>,
    /// Present when there may be more items. A page can be short, or even
    /// empty, and still have a cursor.
    pub cursor: Option<Cursor>,
}

/// Finds items whose index partition attribute equals `partition` and whose
/// index sort attribute is at most `up_to`, lowest first. Each store has its
/// own order for items with the same value, and pages keep to it.
#[derive(Debug, Clone)]
pub struct IndexQuery {
    pub index: String,
    pub partition: Value,
    pub up_to: Value,
    pub limit: usize,
    /// The cursor of the previous page, or `None` to start at the beginning.
    pub cursor: Option<Cursor>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexPage {
    pub entries: Vec<IndexEntry>,
    /// Present when there may be more entries. A page can be short, or even
    /// empty, and still have a cursor. The cursor stays valid when the item it
    /// points to changes or is deleted.
    pub cursor: Option<Cursor>,
}

/// What an index knows about an item.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    pub key: Key,
    /// The value that the index sorts the item by.
    pub sort: Value,
    /// Those of the index's included attributes that the item has.
    pub included: Attributes,
}

#[async_trait]
pub trait KvStore: Send + Sync {
    /// Reads one item, including every write that finished before the call.
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError>;

    /// Reads a partition in sort-key order, including every write that
    /// finished before the call.
    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError>;

    /// Finds candidate items through an index. The result can miss a recent
    /// write and can include items that have since changed or been deleted.
    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError>;

    /// Creates an item or replaces all of its attributes, and returns the new
    /// version.
    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError>;

    /// Changes some attributes of an item that has not changed since `version`
    /// was read, and returns the new version. All other attributes stay as they
    /// are, including any that the caller does not know about. An item that no
    /// longer exists counts as changed.
    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError>;

    /// Deletes an item that has not changed since `version` was read. An item
    /// that no longer exists counts as changed.
    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError>;
}
