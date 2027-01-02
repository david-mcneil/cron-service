//! Turns everything that the service keeps into items of its table: schedules,
//! API keys, registered targets, rules for hosts, message settings, and the leases of
//! servers.
//!
//! What is in the table, and what each attribute is for, is described in `table`.
//! Only this module knows how items are laid out.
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
mod message_settings;
#[cfg(test)]
mod samples;
mod schedules;
mod table;
mod targets;
#[cfg(test)]
mod test_support;
#[cfg(test)]
mod troubled_store;

use kv::{
    Attributes, Changes, Condition, IndexQuery, Key, KvError, KvStore, PartitionQuery, Value,
};

pub use api_keys::{AddKeyOutcome, ApiKeyStorage, KEY_PARTS};
pub use due::{DueItem, DuePage, DueTarget};
pub use encoding::{pick_other_shard, pick_shard};
pub use error::StorageError;
pub use host_rules::HostRuleStorage;
/// Callers get these from this module and hand them back unread, so they need
/// not know the store that they come from.
pub use kv::{Cursor, Version};
pub use leases::{Lease, LeaseStorage, Leases, Presence};
pub use lists::Counted;
pub use message_settings::{MessageSettingStorage, StoredMessageSetting};
pub use schedules::{CreateOutcome, ScheduleStorage, StoredSchedule};
pub use table::table_schema;
pub use targets::TargetStorage;
#[cfg(test)]
pub use troubled_store::{Trouble, TroubledStore};

use table::{CREATED_INDEX, DUE_INDEX, FAILED_INDEX, UNFINISHED_INDEX, attribute};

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

fn to_attributes<const N: usize>(pairs: [(&str, Value); N]) -> Attributes {
    pairs.map(|(name, value)| (name.to_owned(), value)).into()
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
