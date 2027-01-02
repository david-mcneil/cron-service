//! Stores where each tenant wants to be told of its failures.
//!
//! Which URL a tenant can choose is decided in [`crate::failure_messages`].

use std::sync::Arc;

use kv::{Condition, KvStore, StoredItem, Version};

use super::encoding::{path_hash, unreadable};
use super::guard::GuardedStore;
use super::keys::message_setting_key as key_of;
use super::{StorageError, attribute, to_attributes};
use crate::domain::{MessageProgress, MessageSetting, Name, Timestamp, host_and_port};

/// Stores one setting for each tenant that has asked for messages.
pub struct MessageSettingStorage {
    store: GuardedStore,
}

/// A setting with the version that a change of it has to name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredMessageSetting {
    pub setting: MessageSetting,
    version: Version,
}

impl MessageSettingStorage {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self {
            store: GuardedStore::new(store),
        }
    }

    /// Reads the setting of a tenant, including every change that finished before.
    pub async fn get(&self, tenant: &Name) -> Result<Option<StoredMessageSetting>, StorageError> {
        let item = self.store.get(&key_of(tenant)).await?;
        item.map(decode).transpose()
    }

    /// Stores a setting in place of `current`. Fails with [`StorageError::Conflict`]
    /// if that has changed since it was read. The due index lists the next check, if
    /// there is one, in `shard`.
    pub async fn put(
        &self,
        tenant: &Name,
        setting: MessageSetting,
        current: Option<&StoredMessageSetting>,
        shard: u32,
    ) -> Result<StoredMessageSetting, StorageError> {
        let condition = match current {
            Some(stored) => Condition::Unchanged(stored.version.clone()),
            None => Condition::Absent,
        };
        let progress = serde_json::to_string(&setting.progress)
            .map_err(|error| StorageError::Invalid(error.to_string()))?;
        let mut attributes = to_attributes([
            (attribute::TARGET_URL, setting.url.as_str().into()),
            (attribute::CREATED_AT, setting.created_at.as_millis().into()),
            (attribute::PROGRESS, progress.into()),
        ]);
        if let Some(due_at) = setting.progress.due_at {
            let host = host_and_port(&setting.url);
            attributes.extend(to_attributes([
                (attribute::TARGET_HOST, host.into()),
                (attribute::PATH_HASH, path_hash(&setting.url).into()),
                (attribute::DUE_SHARD, i64::from(shard).into()),
                (attribute::DUE_AT, due_at.as_millis().into()),
            ]));
        }
        let key = key_of(tenant);
        let version = self.store.put(&key, attributes, condition).await?;
        Ok(StoredMessageSetting { setting, version })
    }

    /// Deletes the setting of a tenant, if it is still `current`.
    pub async fn remove(
        &self,
        tenant: &Name,
        current: &StoredMessageSetting,
    ) -> Result<(), StorageError> {
        self.store.delete(&key_of(tenant), &current.version).await?;
        Ok(())
    }
}

fn decode(item: StoredItem) -> Result<StoredMessageSetting, StorageError> {
    let value = |name| item.attributes.get(name);
    let url = value(attribute::TARGET_URL).and_then(|url| url.as_str()?.parse().ok());
    let created_at = value(attribute::CREATED_AT).and_then(|time| time.as_integer());
    let progress = value(attribute::PROGRESS).and_then(|progress| progress.as_str());
    let progress: Option<MessageProgress> =
        progress.and_then(|progress| serde_json::from_str(progress).ok());
    match (url, created_at, progress) {
        (Some(url), Some(created_at), Some(progress)) => Ok(StoredMessageSetting {
            setting: MessageSetting {
                url,
                created_at: Timestamp::from_millis(created_at),
                progress,
            },
            version: item.version,
        }),
        _ => Err(unreadable(&item, "it is not a message setting".to_owned())),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use kv::MemoryStore;

    use super::*;
    use crate::storage::{ScheduleStorage, table_schema};
    use crate::test_support::{name, seconds};

    fn setting(due_at: Option<Timestamp>) -> MessageSetting {
        MessageSetting {
            url: "https://shop.example/failures".parse().unwrap(),
            created_at: seconds(10),
            progress: MessageProgress {
                told_until: seconds(20),
                due_at,
                needed_at: seconds(30),
                refusals: 2,
                last_accepted_at: Some(seconds(40)),
                last_error: Some("status 503".to_owned()),
            },
        }
    }

    #[tokio::test]
    async fn a_setting_is_found_in_the_due_index_while_a_check_is_planned() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let settings = MessageSettingStorage::new(store.clone());
        let schedules = ScheduleStorage::new(store, Duration::ZERO);
        let acme = name("acme");
        let mut current = None;
        for due_at in [Some(seconds(50)), None, Some(seconds(60))] {
            let setting = setting(due_at);
            let stored = settings
                .put(&acme, setting.clone(), current.as_ref(), 7)
                .await;
            assert_eq!(settings.get(&acme).await, Ok(Some(stored.clone().unwrap())));
            assert_eq!(stored.as_ref().unwrap().setting, setting);
            current = stored.ok();

            let found = schedules.find_due(7, seconds(100), 10, None).await.unwrap();
            let found = found.items.first();
            assert_eq!(found.map(|item| item.due_at), due_at);
            if let Some(item) = found {
                assert!(item.is_for_messages());
                assert_eq!(item.target.tenant, acme);
                assert_eq!(item.target.host, "shop.example");
            }
        }
    }

    #[tokio::test]
    async fn a_setting_that_has_changed_is_not_overwritten() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let settings = MessageSettingStorage::new(store);
        let acme = name("acme");
        let first = settings.put(&acme, setting(None), None, 1).await.unwrap();
        let again = settings.put(&acme, setting(None), None, 1).await;
        assert_eq!(again, Err(StorageError::Conflict));
        settings
            .put(&acme, setting(None), Some(&first), 1)
            .await
            .unwrap();
        let late = settings.put(&acme, setting(None), Some(&first), 1).await;
        assert_eq!(late, Err(StorageError::Conflict));
        assert_eq!(
            settings.remove(&acme, &first).await,
            Err(StorageError::Conflict)
        );
    }

    /// The form in which settings are in the table. A release that changes it has to read
    /// this one as well.
    #[test]
    fn the_stored_form_does_not_change() {
        let stored = r#"{"told_until":20000,"due_at":50000,"needed_at":30000,"refusals":2,"last_accepted_at":40000,"last_error":"status 503"}"#;
        let progress = setting(Some(seconds(50))).progress;
        assert_eq!(serde_json::to_string(&progress).unwrap(), stored);
        assert_eq!(
            serde_json::from_str::<MessageProgress>(stored).unwrap(),
            progress
        );
        let quiet = r#"{"told_until":20000,"needed_at":30000,"refusals":0}"#;
        let quiet = serde_json::from_str::<MessageProgress>(quiet).unwrap();
        assert_eq!((quiet.due_at, quiet.last_error), (None, None));
        let newer = stored.replace("refusals", "unknown");
        assert!(serde_json::from_str::<MessageProgress>(&newer).is_err());
    }
}
