use std::sync::Arc;

use kv::{Condition, Key, KvError, KvStore, PartitionQuery, StoredItem};

use super::encoding::unreadable;
use super::{RepositoryError, attribute, to_attributes};
use crate::domain::{ApiKey, KeyHash, Timestamp};

const PARTITION_PREFIX: &str = "api-keys#";

/// The keys are in this many partitions, so that reading them all in a short
/// time stays below a store's limit for one partition.
pub const KEY_PARTS: u8 = 16;

/// Stores the API keys of the tenants.
///
/// The hash of a key is its storage key, so a key cannot belong to two tenants.
pub struct ApiKeyRepository {
    store: Arc<dyn KvStore>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum AddKeyOutcome {
    /// It is stored now, or was before.
    Stored(ApiKey),
    OtherTenant,
}

impl ApiKeyRepository {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self { store }
    }

    /// The part that a key is in.
    pub fn part_of(hash: &KeyHash) -> u8 {
        hash.first_digit()
    }

    /// Reads all keys in one part.
    pub async fn list(&self, part: u8) -> Result<Vec<ApiKey>, RepositoryError> {
        let mut keys = Vec::new();
        let mut query = PartitionQuery {
            partition: partition(part),
            limit: 1000,
            cursor: None,
        };
        loop {
            let page = self.store.query(&query).await?;
            for item in page.items {
                match decode(&item) {
                    Ok(key) => keys.push(key),
                    // One damaged key must not lock out everybody else.
                    Err(error) => tracing::error!(%error, "left out an API key"),
                }
            }
            match page.cursor {
                Some(cursor) => query.cursor = Some(cursor),
                None => return Ok(keys),
            }
        }
    }

    pub async fn get(&self, hash: &KeyHash) -> Result<Option<ApiKey>, RepositoryError> {
        let item = self.store.get(&key_of(hash)).await?;
        item.as_ref().map(decode).transpose()
    }

    /// Stores a key. Repeating the call changes nothing.
    pub async fn add(&self, key: &ApiKey) -> Result<AddKeyOutcome, RepositoryError> {
        let attributes = to_attributes([
            (attribute::KEY_TENANT, key.tenant.as_str().into()),
            (attribute::CREATED_AT, key.created_at.as_millis().into()),
        ]);
        let added = self
            .store
            .put(&key_of(&key.hash), attributes, Condition::Absent)
            .await;
        match added {
            Ok(_) => return Ok(AddKeyOutcome::Stored(key.clone())),
            Err(KvError::Conflict) => {}
            Err(error) => return Err(error.into()),
        }
        match self.get(&key.hash).await? {
            Some(existing) if existing.tenant == key.tenant => Ok(AddKeyOutcome::Stored(existing)),
            Some(_) => Ok(AddKeyOutcome::OtherTenant),
            // It was deleted in between. The caller can simply retry.
            None => Err(RepositoryError::Conflict),
        }
    }

    /// Deletes a key. That it does not exist is no error, so that the call can
    /// be repeated.
    pub async fn remove(&self, hash: &KeyHash) -> Result<(), RepositoryError> {
        let key = key_of(hash);
        if let Some(item) = self.store.get(&key).await? {
            self.store.delete(&key, &item.version).await?;
        }
        Ok(())
    }
}

fn partition(part: u8) -> String {
    format!("{PARTITION_PREFIX}{part:x}")
}

fn key_of(hash: &KeyHash) -> Key {
    let part = ApiKeyRepository::part_of(hash);
    Key::new(partition(part), hash.to_string())
}

fn decode(item: &StoredItem) -> Result<ApiKey, RepositoryError> {
    let field = |name| {
        let value = item.attributes.get(name);
        value.ok_or_else(|| unreadable(item, format!("it has no {name:?}")))
    };
    let hash = item.key.sort.as_str().try_into().ok();
    let tenant = field(attribute::KEY_TENANT)?.as_str();
    let created_at = field(attribute::CREATED_AT)?.as_integer();
    match (hash, tenant.map(TryInto::try_into), created_at) {
        (Some(hash), Some(Ok(tenant)), Some(created_at)) => Ok(ApiKey {
            hash,
            tenant,
            created_at: Timestamp::from_millis(created_at),
        }),
        _ => Err(unreadable(item, "it is not an API key".to_owned())),
    }
}

#[cfg(test)]
mod tests {
    use kv::{Attributes, MemoryStore};

    use super::*;
    use crate::repository::table_schema;
    use crate::test_support::{name, seconds};

    fn key(text: &str, tenant: &str) -> ApiKey {
        ApiKey {
            hash: KeyHash::of(text),
            tenant: name(tenant),
            created_at: seconds(1),
        }
    }

    fn new_repository() -> (Arc<MemoryStore>, ApiKeyRepository) {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        (store.clone(), ApiKeyRepository::new(store))
    }

    #[tokio::test]
    async fn a_key_belongs_to_one_tenant() {
        let (_, repository) = new_repository();
        let first = key("k", "acme");
        let stored = AddKeyOutcome::Stored(first.clone());
        assert_eq!(repository.add(&first).await.unwrap(), stored);
        let later = ApiKey {
            created_at: seconds(2),
            ..first.clone()
        };
        assert_eq!(repository.add(&later).await.unwrap(), stored);
        assert_eq!(
            repository.add(&key("k", "globex")).await.unwrap(),
            AddKeyOutcome::OtherTenant
        );
        assert_eq!(repository.get(&first.hash).await, Ok(Some(first.clone())));

        for _ in 0..2 {
            assert_eq!(repository.remove(&first.hash).await, Ok(()));
        }
        assert_eq!(repository.get(&first.hash).await, Ok(None));
    }

    /// More keys than fit on a page, and one item that is not a key.
    #[tokio::test]
    async fn all_readable_keys_are_listed() {
        let (store, repository) = new_repository();
        let count = 17_000;
        for index in 0..count {
            repository
                .add(&key(&format!("k{index}"), "acme"))
                .await
                .unwrap();
        }
        let damaged = Key::new(partition(3), "nonsense");
        store
            .put(&damaged, Attributes::new(), Condition::Absent)
            .await
            .unwrap();
        let mut listed = std::collections::HashSet::new();
        for part in 0..KEY_PARTS {
            for key in repository.list(part).await.unwrap() {
                assert_eq!(ApiKeyRepository::part_of(&key.hash), part);
                assert!(listed.insert(key.hash));
            }
        }
        assert_eq!(listed.len(), count);
    }
}
