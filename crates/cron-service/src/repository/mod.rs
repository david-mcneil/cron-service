//! Stores schedules and shard leases as key-value items.
//!
//! This is the only module that knows how items are laid out:
//!
//! | Item | Partition key | Sort key |
//! |---|---|---|
//! | Schedule | `schedule#<tenant>#<name>` | `schedule` |
//! | Shard lease | `shard-leases` | `<shard, two digits>` |
//!
//! A schedule with work left to do has a `dueAt` attribute, which puts it in
//! the sparse `due` index. A finished schedule has an `expiresAt` attribute
//! instead, after which the store may delete it.

mod leases;
mod schedules;

use std::collections::BTreeMap;

use kv::{IndexSchema, TableSchema, ValueType};

pub use leases::{Lease, LeaseRepository};
pub use schedules::{
    CreateOutcome, DueSchedule, RepositoryError, ScheduleRepository, StoredSchedule,
};

/// How many parts the due index is split into. Workers divide the shards
/// between them, and a store's limits on one index key apply to each shard.
///
/// A schedule stays in the shard it was created in, so this can be raised but
/// not lowered: nobody would look at the shards that were removed. All workers
/// must run with the new number before any server creates schedules with it.
pub const SHARD_COUNT: u32 = 16;

const DUE_INDEX: &str = "due";

mod attribute {
    pub const TENANT: &str = "tenant";
    pub const STATE: &str = "state";
    pub const CREATED_AT: &str = "createdAt";
    pub const DUE_SHARD: &str = "dueShard";
    pub const DUE_AT: &str = "dueAt";
    pub const EXPIRES_AT: &str = "expiresAt";
    pub const SCHEDULE: &str = "schedule";
    pub const LEASE_OWNER: &str = "leaseOwner";
    pub const LEASE_UNTIL: &str = "leaseUntil";
}

/// The table that this service needs.
pub fn table_schema(table_name: &str) -> TableSchema {
    use ValueType::{Integer, String};
    let attributes = [
        // Nothing reads the first three yet. They are stored from the start so
        // that an index for listing schedules can be added without rewriting
        // every item.
        (attribute::TENANT, String),
        (attribute::STATE, String),
        (attribute::CREATED_AT, Integer),
        (attribute::DUE_SHARD, Integer),
        (attribute::DUE_AT, Integer),
        (attribute::EXPIRES_AT, Integer),
        (attribute::SCHEDULE, String),
        (attribute::LEASE_OWNER, String),
        (attribute::LEASE_UNTIL, Integer),
    ];
    TableSchema {
        name: table_name.to_owned(),
        attributes: BTreeMap::from(attributes.map(|(name, kind)| (name.to_owned(), kind))),
        indexes: vec![IndexSchema {
            name: DUE_INDEX.to_owned(),
            partition_attribute: attribute::DUE_SHARD.to_owned(),
            sort_attribute: attribute::DUE_AT.to_owned(),
        }],
        expiry_attribute: Some(attribute::EXPIRES_AT.to_owned()),
    }
}
