//! Stores where each tenant wants to be told of its failures.
//!
//! Which URL a tenant can choose is decided in [`crate::failure_messages`].

use std::sync::Arc;

use kv::{Condition, Key, KvStore, StoredItem, Version};

use super::encoding::unreadable;
use super::guard::GuardedStore;
use super::keys::{Kind, partition};
use super::{StorageError, attribute, to_attributes};
use crate::domain::{MessageSetting, Name, Timestamp};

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
    /// if that has changed since it was read.
    pub async fn put(
        &self,
        tenant: &Name,
        setting: &MessageSetting,
        current: Option<&StoredMessageSetting>,
    ) -> Result<(), StorageError> {
        let condition = match current {
            Some(stored) => Condition::Unchanged(stored.version.clone()),
            None => Condition::Absent,
        };
        let attributes = to_attributes([
            (attribute::TARGET_URL, setting.url.as_str().into()),
            (attribute::CREATED_AT, setting.created_at.as_millis().into()),
        ]);
        self.store
            .put(&key_of(tenant), attributes, condition)
            .await?;
        Ok(())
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

/// Each setting has a partition to itself, as a schedule does.
fn key_of(tenant: &Name) -> Key {
    Key::new(
        partition(Kind::MessageSetting, [tenant.as_str()]),
        "setting",
    )
}

fn decode(item: StoredItem) -> Result<StoredMessageSetting, StorageError> {
    let value = |name| item.attributes.get(name);
    let url = value(attribute::TARGET_URL).and_then(|url| url.as_str()?.parse().ok());
    let created_at = value(attribute::CREATED_AT).and_then(|time| time.as_integer());
    match (url, created_at) {
        (Some(url), Some(created_at)) => Ok(StoredMessageSetting {
            setting: MessageSetting {
                url,
                created_at: Timestamp::from_millis(created_at),
            },
            version: item.version,
        }),
        _ => Err(unreadable(&item, "it is not a message setting".to_owned())),
    }
}
