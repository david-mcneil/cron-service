//! Refuses every write that could lose something that a tenant still needs.
//!
//! All the other files here write through this one. They are careful already, but
//! a mistake in one of them could delete the schedules of every tenant, and
//! nobody could bring them back. So the rules are written down here once more,
//! apart from the code that has to keep to them:
//!
//! - A schedule is never deleted. It finishes, and expires some days later.
//! - A schedule with work left is never replaced by another one.
//! - A schedule either has work left and is in the `due` index, or it has finished
//!   and expires. It is never both, or the store would delete it before its event
//!   is delivered. It is never neither, or nobody would ever look at it again.
//! - A write never removes what a schedule was accepted with, or how far it got.
//! - An input is never overwritten, and only deleted if its schedule does not refer
//!   to it.
//! - An item is of a kind that is known here. A schedule under a mistyped key would
//!   otherwise have no protection, and nobody would notice.
//!
//! The other kinds need no rules. Tenants and operators can add their keys, targets,
//! rules for hosts and message settings again, and servers renew their leases all the
//! time.
//!
//! A write that breaks a rule is a mistake in this program. It fails, and is logged
//! as an error. The access rights in the README forbid some of it in the database
//! as well.

use std::sync::Arc;

use kv::{
    Attributes, Changes, Condition, IndexPage, IndexQuery, Key, KvError, KvStore, Page,
    PartitionQuery, StoredItem, Version,
};

use super::attribute;
use super::keys::{Kind, kind_of, schedule_key_of_input};

/// The store, for all that this module reads and writes.
#[derive(Clone)]
pub struct GuardedStore(Arc<dyn KvStore>);

impl GuardedStore {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self(store)
    }

    /// See [`KvStore::get`].
    pub async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        self.0.get(key).await
    }

    /// See [`KvStore::query`].
    pub async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        self.0.query(query).await
    }

    /// See [`KvStore::query_index`].
    pub async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        self.0.query_index(query).await
    }

    /// See [`KvStore::put`].
    pub async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        let has = |name| attributes.contains_key(name);
        match known_kind(key)? {
            Kind::Schedule if !attribute::OF_EVERY_SCHEDULE.into_iter().all(has) => {
                return Err(refused(key, "it would leave out a part of the schedule"));
            }
            Kind::Schedule if has(attribute::DUE_AT) == has(attribute::EXPIRES_AT) => {
                return Err(refused(key, NOT_ONE_OF_BOTH));
            }
            // Only happens when a name is used again, so the read costs little.
            Kind::Schedule if condition != Condition::Absent && !self.has_finished(key).await? => {
                return Err(refused(key, "it would replace a schedule with work left"));
            }
            Kind::Input if condition != Condition::Absent => {
                return Err(refused(key, "it would overwrite an input"));
            }
            Kind::Schedule | Kind::Input => {}
            Kind::Server | Kind::ApiKey | Kind::Target | Kind::HostRule | Kind::MessageSetting => {}
        }
        self.0.put(key, attributes, condition).await
    }

    /// See [`KvStore::update`].
    pub async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        let is_removed = |name| changes.get(name) == Some(&None);
        // Whether the item has it afterward, if it changes.
        let has = |name| changes.get(name).map(Option::is_some);
        let keeps_to_one = matches!(
            (has(attribute::DUE_AT), has(attribute::EXPIRES_AT)),
            (None, None) | (Some(true), Some(false)) | (Some(false), Some(true))
        );
        match known_kind(key)? {
            Kind::Schedule if attribute::OF_EVERY_SCHEDULE.into_iter().any(is_removed) => {
                return Err(refused(key, "it would remove a part of the schedule"));
            }
            Kind::Schedule if !keeps_to_one => return Err(refused(key, NOT_ONE_OF_BOTH)),
            Kind::Input if changes.contains_key(attribute::INPUT) => {
                return Err(refused(key, "it would change an input"));
            }
            Kind::Schedule | Kind::Input => {}
            Kind::Server | Kind::ApiKey | Kind::Target | Kind::HostRule | Kind::MessageSetting => {}
        }
        self.0.update(key, changes, version).await
    }

    /// See [`KvStore::delete`].
    pub async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        match known_kind(key)? {
            Kind::Schedule => return Err(refused(key, "schedules are never deleted")),
            Kind::Input if self.is_needed(key).await? => {
                return Err(refused(key, "its schedule refers to it"));
            }
            Kind::Input => {}
            Kind::Server | Kind::ApiKey | Kind::Target | Kind::HostRule | Kind::MessageSetting => {}
        }
        self.0.delete(key, version).await
    }

    /// Whether nothing is left to do for the schedule that is stored now. If another
    /// one is stored before the write, the condition of the write fails.
    async fn has_finished(&self, schedule: &Key) -> Result<bool, KvError> {
        let schedule = self.0.get(schedule).await?;
        Ok(schedule.is_none_or(|item| item.attributes.contains_key(attribute::EXPIRES_AT)))
    }

    /// Whether a schedule refers to this input. Once it does not, it never will
    /// again, because every update makes a key of its own.
    async fn is_needed(&self, input: &Key) -> Result<bool, KvError> {
        let schedule = self.0.get(&schedule_key_of_input(input)).await?;
        let referred = schedule.as_ref().and_then(|schedule| {
            let key = schedule.attributes.get(attribute::INPUT_KEY)?;
            key.as_str()
        });
        Ok(referred == Some(&input.sort))
    }
}

const NOT_ONE_OF_BOTH: &str =
    "a schedule has either a due time or a time at which it expires, and never both or neither";

fn known_kind(key: &Key) -> Result<Kind, KvError> {
    kind_of(key).ok_or_else(|| refused(key, "no kind of item has such a key"))
}

fn refused(key: &Key, reason: &str) -> KvError {
    tracing::error!(?key, reason, "refused a write that could lose data");
    KvError::Invalid(format!("refused a write to {key:?}: {reason}"))
}

#[cfg(test)]
mod tests {
    use super::super::keys::input_key;
    use super::super::test_support::*;
    use super::*;
    use crate::test_support::{seconds, test_schedule};

    /// What the guard says to a write of `changes` to a stored schedule.
    async fn update(changes: &[(&str, Option<kv::Value>)]) -> Result<Version, KvError> {
        let (store, storage) = new_storage();
        let schedule = test_schedule("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        let version = store.get(&key(&schedule)).await.unwrap().unwrap().version;
        let changes = changes.iter().cloned();
        let changes = changes.map(|(name, value)| (name.to_owned(), value));
        let guarded = GuardedStore::new(store);
        guarded
            .update(&key(&schedule), changes.collect(), &version)
            .await
    }

    #[tokio::test]
    async fn no_schedule_can_be_deleted() {
        let (store, storage) = new_storage();
        let schedule = test_schedule("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        let guarded = GuardedStore::new(store.clone());
        let deleted = guarded.delete(&item.key, &item.version).await;
        assert!(matches!(deleted, Err(KvError::Invalid(_))), "{deleted:?}");
        assert_eq!(store.get(&item.key).await, Ok(Some(item)));
    }

    #[tokio::test]
    async fn no_schedule_with_work_left_can_be_replaced() {
        let (store, storage) = new_storage();
        let schedule = test_schedule("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        let guarded = GuardedStore::new(store.clone());
        let replace = async || {
            let item = store.get(&key(&schedule)).await.unwrap().unwrap();
            let condition = Condition::Unchanged(item.version);
            guarded.put(&item.key, item.attributes, condition).await
        };
        let replaced = replace().await;
        assert!(matches!(replaced, Err(KvError::Invalid(_))), "{replaced:?}");

        let stored = get(&storage, "a", 0).await.unwrap();
        storage.update(&stored, canceled("a", 0)).await.unwrap();
        assert!(replace().await.is_ok());
    }

    /// Such an item would have no protection.
    #[tokio::test]
    async fn no_item_of_an_unknown_kind_can_be_written() {
        let (store, storage) = new_storage();
        let schedule = test_schedule("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        let mistyped = Key::new(format!("s{}", item.key.partition), &item.key.sort);
        let guarded = GuardedStore::new(store.clone());
        let put = guarded.put(&mistyped, item.attributes.clone(), Condition::Absent);
        let put = put.await;
        assert!(matches!(put, Err(KvError::Invalid(_))), "{put:?}");

        // Even if one is there already.
        let put = store.put(&mistyped, item.attributes, Condition::Absent);
        let version = put.await.unwrap();
        let updated = guarded.update(&mistyped, Changes::new(), &version).await;
        assert!(matches!(updated, Err(KvError::Invalid(_))), "{updated:?}");
        let deleted = guarded.delete(&mistyped, &version).await;
        assert!(matches!(deleted, Err(KvError::Invalid(_))), "{deleted:?}");
    }

    /// The store deletes what expires, so this would be the same as deleting it.
    #[tokio::test]
    async fn no_schedule_with_work_left_can_expire() {
        let due = (attribute::DUE_AT, Some(1.into()));
        let not_due = (attribute::DUE_AT, None);
        let expires = (attribute::EXPIRES_AT, Some(1.into()));
        let stays = (attribute::EXPIRES_AT, None);
        for allowed in [
            vec![due.clone(), stays.clone()],
            vec![not_due.clone(), expires.clone()],
            vec![(attribute::DUE_SHARD, Some(1.into()))],
        ] {
            assert!(update(&allowed).await.is_ok(), "{allowed:?}");
        }
        for refused in [
            vec![due.clone(), expires.clone()],
            vec![not_due.clone(), stays],
            vec![expires],
            vec![not_due],
        ] {
            let result = update(&refused).await;
            assert!(matches!(result, Err(KvError::Invalid(_))), "{refused:?}");
        }
    }

    #[tokio::test]
    async fn no_part_of_a_schedule_can_be_removed() {
        for name in attribute::OF_EVERY_SCHEDULE {
            let result = update(&[(name, None)]).await;
            assert!(matches!(result, Err(KvError::Invalid(_))), "{name}");
        }
        let (store, storage) = new_storage();
        let schedule = test_schedule("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        let guarded = GuardedStore::new(store);
        for name in attribute::OF_EVERY_SCHEDULE {
            let mut attributes = item.attributes.clone();
            attributes.remove(name);
            let condition = Condition::Unchanged(item.version.clone());
            let result = guarded.put(&item.key, attributes, condition).await;
            assert!(matches!(result, Err(KvError::Invalid(_))), "{name}");
        }
    }

    /// Without its input, a schedule cannot be delivered.
    #[tokio::test]
    async fn an_input_that_its_schedule_refers_to_cannot_be_lost() {
        let (store, storage) = new_storage();
        let schedule = with_large_input("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        let input = input_key(&schedule.tenant, &schedule.name, &schedule.id, None);
        let item = store.get(&input).await.unwrap().unwrap();
        let guarded = GuardedStore::new(store.clone());

        let deleted = guarded.delete(&item.key, &item.version).await;
        assert!(matches!(deleted, Err(KvError::Invalid(_))), "{deleted:?}");
        let changes = Changes::from([(attribute::INPUT.to_owned(), Some("other".into()))]);
        let changed = guarded.update(&item.key, changes, &item.version).await;
        assert!(matches!(changed, Err(KvError::Invalid(_))), "{changed:?}");
        let condition = Condition::Unchanged(item.version.clone());
        let replaced = guarded
            .put(&item.key, item.attributes.clone(), condition)
            .await;
        assert!(matches!(replaced, Err(KvError::Invalid(_))), "{replaced:?}");
        assert_eq!(store.get(&item.key).await, Ok(Some(item)));
    }
}
