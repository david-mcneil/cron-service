//! Turns everything that the service keeps into items of its table: schedules,
//! API keys, registered targets, rules for hosts, and the leases of servers.
//!
//! The table is in a key-value store, which finds an item by its partition key
//! and its sort key. This is the only module that knows how items are laid out:
//!
//! | Item | Partition key | Sort key |
//! |---|---|---|
//! | Schedule | `schedule~<tenant>~<name>` | `schedule` |
//! | Large input | `input~<tenant>~<name>` | `input<schedule id>`, and after an update `input<schedule id>t<time>` |
//! | Shard lease | `servers` | `shard<shard>` |
//! | Running server | `servers` | `server<server id>` |
//! | API key | `api-keys~<first digit>` | the hash of the key |
//! | Registered target | `targets~<tenant>` | the hash of the URL |
//! | Rule for a host | `hosts` | the hash of the host |
//!
//! The item of a schedule keeps what was accepted (`schedule`) apart from how
//! far its delivery has got (`progress`). A delivery writes `progress` and the
//! attributes that follow from it, moves the schedule to another shard before a
//! retry, and leaves all other attributes as they are. Only an update that the
//! caller asked for writes `schedule` again.
//!
//! All of these are written through `guard`, which refuses a write that could lose
//! a schedule or its input.
//!
//! Releases that share a table have to respect each other's data:
//!
//! - An attribute that a release does not know stays in the item.
//! - A field that it does not know inside `schedule` or `progress` makes it
//!   refuse the schedule. It would otherwise deliver something other than what
//!   was accepted, or erase the field with its next change.
//!
//! A schedule with work left to do has a `dueAt` attribute, which puts it in
//! the sparse `due` index. A finished schedule has an `expiresAt` attribute
//! instead, after which the store may delete it.
//! One that has failed also has a `failedOrder` attribute, which puts it in the
//! sparse `failed` index of its tenant.
//!
//! The `created` index lists all schedules of a tenant, and they are counted in it.
//! Deliveries do not change what it holds, so they cost no writes to it. Only
//! schedules have both of the attributes that it needs.
//!
//! The sparse `unfinished` index holds the schedules of a tenant that have work
//! left, so that they can be counted. A schedule enters it when it is created
//! and leaves it when it finishes, and nothing in between costs a write to it.

// A new state or kind of item needs a decision wherever they are told apart.
#![warn(clippy::wildcard_enum_match_arm)]

mod api_keys;
mod due;
mod encoding;
mod error;
mod guard;
mod host_rules;
mod inputs;
mod keys;
mod leases;
mod lists;
#[cfg(test)]
mod samples;
mod schedules;
mod targets;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod troubled_store;

use std::collections::BTreeMap;

use kv::{
    Attributes, Changes, Condition, IndexQuery, IndexSchema, Key, KvError, KvStore, PartitionQuery,
    TableSchema, Value, ValueType,
};

pub use api_keys::{AddKeyOutcome, ApiKeyStorage, KEY_PARTS};
pub use due::{DuePage, DueSchedule, DueTarget};
pub use encoding::pick_shard;
pub use error::StorageError;
pub use host_rules::HostRuleStorage;
/// Callers get these from this module and hand them back unread, so they need
/// not know the store that they come from.
pub use kv::{Cursor, Version};
pub use leases::{Lease, LeaseStorage, Leases, Presence};
pub use lists::Counted;
pub use schedules::{CreateOutcome, ScheduleStorage, StoredSchedule};
pub use targets::TargetStorage;
#[cfg(test)]
pub use troubled_store::{Trouble, TroubledStore};

/// How many parts the due index is split into. Servers divide the shards
/// between them, and a store's limits on one index key apply to each shard.
/// The number therefore limits how many events the whole service can start per
/// second. More shards cost more polls and lease renewals, also at quiet times.
///
/// This can be raised but not lowered: nobody would look at the schedules in
/// the shards that were removed. Raising it takes two deployments. First raise
/// this number. Once every server runs that version, raise [`SHARDS_IN_USE`].
pub const SHARD_COUNT: u32 = 256;

/// How many of the shards schedules are put in.
const SHARDS_IN_USE: u32 = 256;
const _: () = assert!(SHARDS_IN_USE <= SHARD_COUNT);

const DUE_INDEX: &str = "due";
const FAILED_INDEX: &str = "failed";
const CREATED_INDEX: &str = "created";
const UNFINISHED_INDEX: &str = "unfinished";

mod attribute {
    /// What a schedule cannot be delivered or listed without.
    pub const OF_EVERY_SCHEDULE: [&str; 7] = [
        TENANT,
        CREATED_AT,
        STATE,
        TARGET_HOST,
        DUE_SHARD,
        SCHEDULE,
        PROGRESS,
    ];

    /// Whose schedule it is.
    pub const TENANT: &str = "tenant";
    /// Whose API key it is. This has a name of its own because an index lists
    /// what has a `tenant`.
    pub const KEY_TENANT: &str = "keyTenant";
    pub const STATE: &str = "state";
    pub const CREATED_AT: &str = "createdAt";
    /// The host that the event goes to. The due index carries it.
    pub const TARGET_HOST: &str = "targetHost";
    pub const DUE_SHARD: &str = "dueShard";
    pub const DUE_AT: &str = "dueAt";
    /// When the schedule was created, for as long as it has work left.
    pub const UNFINISHED_SINCE: &str = "unfinishedSince";
    /// When the schedule failed, as a negative number. An index lists its lowest
    /// values first, so this puts the latest failure first.
    pub const FAILED_ORDER: &str = "failedOrder";
    pub const EXPIRES_AT: &str = "expiresAt";
    pub const SCHEDULE: &str = "schedule";
    pub const PROGRESS: &str = "progress";
    pub const INPUT_KEY: &str = "inputKey";
    pub const INPUT: &str = "input";

    /// The URL of a registered target.
    pub const TARGET_URL: &str = "targetUrl";
    pub const CODE_HASH: &str = "codeHash";

    pub const HOST: &str = "host";
    pub const HOST_ACCESS: &str = "hostAccess";

    pub const LEASE_OWNER: &str = "leaseOwner";
    pub const LEASE_UNTIL: &str = "leaseUntil";
    pub const RUNNING_SINCE: &str = "runningSince";
}

fn to_attributes<const N: usize>(pairs: [(&str, Value); N]) -> Attributes {
    pairs.map(|(name, value)| (name.to_owned(), value)).into()
}

/// The table that this service needs.
pub fn table_schema(table_name: &str) -> TableSchema {
    use ValueType::{Integer, String};
    let attributes = [
        (attribute::TENANT, String),
        (attribute::KEY_TENANT, String),
        // For people who look at the table. Nothing reads it.
        (attribute::STATE, String),
        (attribute::CREATED_AT, Integer),
        (attribute::TARGET_HOST, String),
        (attribute::DUE_SHARD, Integer),
        (attribute::DUE_AT, Integer),
        (attribute::UNFINISHED_SINCE, Integer),
        (attribute::FAILED_ORDER, Integer),
        (attribute::EXPIRES_AT, Integer),
        (attribute::SCHEDULE, String),
        (attribute::PROGRESS, String),
        (attribute::INPUT_KEY, String),
        (attribute::INPUT, String),
        (attribute::TARGET_URL, String),
        (attribute::CODE_HASH, String),
        (attribute::HOST, String),
        (attribute::HOST_ACCESS, String),
        (attribute::LEASE_OWNER, String),
        (attribute::LEASE_UNTIL, Integer),
        (attribute::RUNNING_SINCE, Integer),
    ];
    TableSchema {
        name: table_name.to_owned(),
        attributes: BTreeMap::from(attributes.map(|(name, kind)| (name.to_owned(), kind))),
        indexes: vec![
            IndexSchema {
                name: DUE_INDEX.to_owned(),
                partition_attribute: attribute::DUE_SHARD.to_owned(),
                sort_attribute: attribute::DUE_AT.to_owned(),
                included_attributes: vec![attribute::TARGET_HOST.to_owned()],
            },
            IndexSchema {
                name: FAILED_INDEX.to_owned(),
                partition_attribute: attribute::TENANT.to_owned(),
                sort_attribute: attribute::FAILED_ORDER.to_owned(),
                included_attributes: Vec::new(),
            },
            IndexSchema {
                name: CREATED_INDEX.to_owned(),
                partition_attribute: attribute::TENANT.to_owned(),
                sort_attribute: attribute::CREATED_AT.to_owned(),
                included_attributes: Vec::new(),
            },
            IndexSchema {
                name: UNFINISHED_INDEX.to_owned(),
                partition_attribute: attribute::TENANT.to_owned(),
                sort_attribute: attribute::UNFINISHED_SINCE.to_owned(),
                included_attributes: Vec::new(),
            },
        ],
        expiry_attribute: Some(attribute::EXPIRES_AT.to_owned()),
    }
}

/// Tries every kind of access that the service needs and changes nothing, so
/// that a wrong table name or a missing permission shows when a server starts.
pub async fn check_access(store: &dyn KvStore) -> Result<(), StorageError> {
    let key = Key::new("access-check", "none");
    store.get(&key).await?;
    store
        .query(&PartitionQuery {
            partition: key.partition.clone(),
            limit: 1,
            cursor: None,
        })
        .await?;
    let indexes = [
        (DUE_INDEX, 0.into()),
        (FAILED_INDEX, key.partition.as_str().into()),
        (CREATED_INDEX, key.partition.as_str().into()),
        (UNFINISHED_INDEX, key.partition.as_str().into()),
    ];
    for (index, partition) in indexes {
        store
            .query_index(&IndexQuery {
                index: index.to_owned(),
                partition,
                up_to: 0.into(),
                limit: 1,
                cursor: None,
            })
            .await?;
    }
    // No item has this version, so a store that allows writes answers that
    // the item has changed.
    let version = Version::new("none");
    let condition = Condition::Unchanged(version.clone());
    let writes = [
        store
            .put(&key, Attributes::new(), condition)
            .await
            .map(|_| ()),
        store
            .update(&key, Changes::new(), &version)
            .await
            .map(|_| ()),
        store.delete(&key, &version).await,
    ];
    for result in writes {
        match result {
            Ok(()) | Err(KvError::Conflict) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use kv::MemoryStore;

    use super::*;

    #[tokio::test]
    async fn checking_access_finds_a_missing_index_and_changes_nothing() {
        let store = MemoryStore::new(table_schema("test"));
        assert_eq!(check_access(&store).await, Ok(()));
        let key = Key::new("access-check", "none");
        assert_eq!(store.get(&key).await, Ok(None));

        for missing in [DUE_INDEX, FAILED_INDEX, CREATED_INDEX, UNFINISHED_INDEX] {
            let mut schema = table_schema("test");
            schema.indexes.retain(|index| index.name != missing);
            let result = check_access(&MemoryStore::new(schema)).await;
            assert!(result.is_err(), "{missing}");
        }
    }
}
