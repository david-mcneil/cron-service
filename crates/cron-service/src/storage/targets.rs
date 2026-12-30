//! Stores the targets that tenants have registered.
//!
//! What a tenant has to do to register one is decided in [`crate::targets`].

use std::sync::Arc;

use kv::{Condition, Key, KvStore, PartitionQuery, StoredItem, Version};
use url::Url;

use super::encoding::unreadable;
use super::keys::{hash_of, partition};
use super::{StorageError, attribute, to_attributes};
use crate::domain::{Name, RegisteredTarget, Registration, Timestamp};

/// Stores the targets that tenants have registered.
///
/// All targets of a tenant are in one partition, and there are few of them, so
/// one small query finds the one that covers a URL.
pub struct TargetStorage {
    store: Arc<dyn KvStore>,
}

/// A target with the version that a change of it has to name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredTarget {
    pub target: RegisteredTarget,
    version: Version,
}

impl TargetStorage {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self { store }
    }

    /// The targets of a tenant, without those whose code has run out.
    pub async fn list(
        &self,
        tenant: &Name,
        now: Timestamp,
    ) -> Result<Vec<RegisteredTarget>, StorageError> {
        let mut targets = Vec::new();
        let mut query = PartitionQuery {
            partition: partition_of(tenant),
            limit: 1000,
            cursor: None,
        };
        loop {
            let page = self.store.query(&query).await?;
            for item in page.items {
                match decode(item) {
                    Ok(stored) => targets.push(stored.target),
                    // The others still count.
                    Err(error) => tracing::error!(%error, "left out a target"),
                }
            }
            match page.cursor {
                Some(cursor) => query.cursor = Some(cursor),
                None => break,
            }
        }
        targets.retain(|target| is_valid(target, now));
        Ok(targets)
    }

    pub async fn get(
        &self,
        tenant: &Name,
        url: &Url,
        now: Timestamp,
    ) -> Result<Option<StoredTarget>, StorageError> {
        let item = self.store.get(&key_of(tenant, url)).await?;
        let stored = item.map(decode).transpose()?;
        Ok(stored.filter(|stored| is_valid(&stored.target, now)))
    }

    /// Stores a target in place of the one with the same URL. If that is
    /// confirmed, it stays and is returned. Fails with
    /// [`StorageError::Conflict`] if it has changed at the same time.
    pub async fn put_unless_confirmed(
        &self,
        tenant: &Name,
        target: &RegisteredTarget,
    ) -> Result<Option<RegisteredTarget>, StorageError> {
        let key = key_of(tenant, &target.url);
        let condition = match self.store.get(&key).await? {
            Some(item) => {
                let condition = Condition::Unchanged(item.version.clone());
                // One that cannot be read is replaced.
                if let Ok(stored) = decode(item)
                    && stored.target.is_confirmed()
                {
                    return Ok(Some(stored.target));
                }
                condition
            }
            None => Condition::Absent,
        };
        self.write(&key, target, condition).await?;
        Ok(None)
    }

    /// Stores what has become of `current`, unless it has changed since it was
    /// read.
    pub async fn replace(
        &self,
        tenant: &Name,
        current: &StoredTarget,
        target: &RegisteredTarget,
    ) -> Result<(), StorageError> {
        let condition = Condition::Unchanged(current.version.clone());
        self.write(&key_of(tenant, &target.url), target, condition)
            .await
    }

    async fn write(
        &self,
        key: &Key,
        target: &RegisteredTarget,
        condition: Condition,
    ) -> Result<(), StorageError> {
        let mut attributes = to_attributes([
            (attribute::TARGET_URL, target.url.as_str().into()),
            (attribute::CREATED_AT, target.created_at.as_millis().into()),
        ]);
        // The store deletes a target that nobody confirms.
        if let Registration::Pending {
            code_hash,
            expires_at,
        } = &target.state
        {
            attributes.extend(to_attributes([
                (attribute::CODE_HASH, code_hash.as_str().into()),
                (attribute::EXPIRES_AT, expires_at.as_seconds().into()),
            ]));
        }
        self.store.put(key, attributes, condition).await?;
        Ok(())
    }

    /// Deletes a target. That there is none is no error, so that the call can be
    /// repeated.
    pub async fn remove(&self, tenant: &Name, url: &Url) -> Result<(), StorageError> {
        let key = key_of(tenant, url);
        if let Some(item) = self.store.get(&key).await? {
            self.store.delete(&key, &item.version).await?;
        }
        Ok(())
    }
}

/// Stores delete expired items late, so this has to be checked.
fn is_valid(target: &RegisteredTarget, now: Timestamp) -> bool {
    match &target.state {
        Registration::Pending { expires_at, .. } => now < *expires_at,
        Registration::Confirmed => true,
    }
}

fn partition_of(tenant: &Name) -> String {
    partition(["targets", tenant.as_str()])
}

fn key_of(tenant: &Name, url: &Url) -> Key {
    Key::new(partition_of(tenant), hash_of(url.as_str()))
}

fn decode(item: StoredItem) -> Result<StoredTarget, StorageError> {
    let text = |name| item.attributes.get(name).and_then(|value| value.as_str());
    let number = |name| {
        item.attributes
            .get(name)
            .and_then(|value| value.as_integer())
    };
    let url = text(attribute::TARGET_URL).and_then(|url| url.parse().ok());
    let state = match (text(attribute::CODE_HASH), number(attribute::EXPIRES_AT)) {
        (Some(code_hash), Some(expires_at)) => Some(Registration::Pending {
            code_hash: code_hash.to_owned(),
            expires_at: Timestamp::from_millis(expires_at.saturating_mul(1000)),
        }),
        (None, None) => Some(Registration::Confirmed),
        _ => None,
    };
    match (url, state, number(attribute::CREATED_AT)) {
        (Some(url), Some(state), Some(created_at)) => Ok(StoredTarget {
            target: RegisteredTarget {
                url,
                created_at: Timestamp::from_millis(created_at),
                state,
            },
            version: item.version,
        }),
        _ => Err(unreadable(&item, "it is not a target".to_owned())),
    }
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

    use kv::{Attributes, MemoryStore};

    use super::*;
    use crate::storage::table_schema;
    use crate::test_support::{name, seconds};

    #[tokio::test]
    async fn a_pending_target_runs_out_and_a_confirmed_one_does_not() {
        // The store deletes what has expired by its own clock.
        let store = MemoryStore::new(table_schema("test")).with_clock(|| UNIX_EPOCH);
        let store = Arc::new(store);
        let storage = TargetStorage::new(store.clone());
        let tenant = name("acme");
        let url: Url = "https://example.com/hook".parse().unwrap();
        let pending = RegisteredTarget {
            url: url.clone(),
            created_at: seconds(1),
            state: Registration::Pending {
                code_hash: "ab".to_owned(),
                expires_at: seconds(10),
            },
        };
        let put = async || storage.put_unless_confirmed(&tenant, &pending).await;
        assert_eq!(put().await, Ok(None));
        let stored = storage.get(&tenant, &url, seconds(9)).await.unwrap();
        let stored = stored.unwrap();
        assert_eq!(stored.target, pending);
        assert_eq!(storage.get(&tenant, &url, seconds(10)).await, Ok(None));
        assert_eq!(storage.list(&tenant, seconds(10)).await, Ok(vec![]));

        let confirmed = RegisteredTarget {
            state: Registration::Confirmed,
            ..pending.clone()
        };
        let replace = async || storage.replace(&tenant, &stored, &confirmed).await;
        assert_eq!(replace().await, Ok(()));
        assert_eq!(replace().await, Err(StorageError::Conflict));
        // A new code that was asked for before the old one was returned.
        assert_eq!(put().await, Ok(Some(confirmed.clone())));
        let later = seconds(1_000_000);
        assert_eq!(storage.list(&tenant, later).await, Ok(vec![confirmed]));
        assert_eq!(storage.list(&name("globex"), later).await, Ok(vec![]));

        // One that cannot be read does not hide the others.
        let damaged = Key::new(partition_of(&tenant), "0");
        let put = store.put(&damaged, Attributes::new(), Condition::Absent);
        put.await.unwrap();
        assert_eq!(storage.list(&tenant, later).await.unwrap().len(), 1);
        storage.remove(&tenant, &url).await.unwrap();
        storage.remove(&tenant, &url).await.unwrap();
        assert_eq!(storage.list(&tenant, later).await, Ok(vec![]));
    }
}
