//! A key-value store interface that behaves the same on every cloud.
//!
//! The contract is the common ground between DynamoDB, Firestore, Cosmos DB
//! and Postgres:
//!
//! - Items are addressed by a partition key and a sort key, and items that
//!   share a partition are read in sort-key order.
//! - Reads by key and by partition are strongly consistent.
//! - Every write is a compare-and-swap on one item.
//! - Indexes are sparse, eventually consistent and not unique. An index query
//!   returns keys, sort values and the attributes that the index includes. All
//!   of these can be out of date, so a caller has to read the item, strongly,
//!   before acting on it.
//! - Items past their expiry time are deleted eventually. Until then they are
//!   still returned, so readers check the expiry themselves.
//!
//! Multi-item transactions are left out. They can be added for items that
//! share a partition, which is the scope all four stores support.

#[cfg(feature = "conformance")]
pub mod conformance;
mod error;
mod item;
mod memory;
mod schema;
mod store;

pub use error::KvError;
pub use item::{Attributes, Changes, Key, StoredItem, Value, ValueType, Version};
pub use memory::MemoryStore;
pub use schema::{IndexSchema, MAX_INTEGER, TableSchema};
pub use store::{
    Condition, Cursor, IndexEntry, IndexPage, IndexQuery, KvStore, Page, PartitionQuery,
};
