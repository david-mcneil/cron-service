use std::collections::BTreeMap;
use std::sync::Arc;

use kv::{Attributes, Condition, Key, KvError, KvStore, PartitionQuery, StoredItem, Version};

use super::{SHARD_COUNT, attribute};
use crate::domain::Timestamp;

const PARTITION: &str = "shard-leases";

/// A worker's claim on polling one shard, which ends by itself at `until`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub owner: String,
    pub until: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredLease {
    pub lease: Lease,
    pub version: Version,
}

pub struct LeaseRepository {
    store: Arc<dyn KvStore>,
}

impl LeaseRepository {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self { store }
    }

    /// Reads all leases, by shard. Shards that were never leased are missing.
    pub async fn list(&self) -> Result<BTreeMap<u32, StoredLease>, KvError> {
        let mut leases = BTreeMap::new();
        let mut query = PartitionQuery {
            partition: PARTITION.to_owned(),
            // One more than there are. A store may offer another page after a
            // full one, and this runs before every renewal.
            limit: SHARD_COUNT as usize + 1,
            cursor: None,
        };
        loop {
            let page = self.store.query(&query).await?;
            leases.extend(page.items.into_iter().filter_map(to_stored));
            match page.cursor {
                Some(cursor) => query.cursor = Some(cursor),
                None => return Ok(leases),
            }
        }
    }

    /// Writes a lease, provided it has not changed since `current` was read.
    pub async fn put(
        &self,
        shard: u32,
        lease: &Lease,
        current: Option<&Version>,
    ) -> Result<Version, KvError> {
        let condition = match current {
            Some(version) => Condition::Unchanged(version.clone()),
            None => Condition::Absent,
        };
        let attributes = Attributes::from([
            (
                attribute::LEASE_OWNER.to_owned(),
                lease.owner.as_str().into(),
            ),
            (
                attribute::LEASE_UNTIL.to_owned(),
                lease.until.as_millis().into(),
            ),
        ]);
        self.store
            .put(&lease_key(shard), attributes, condition)
            .await
    }

    /// Gives up a lease, so that another worker can take the shard at once.
    pub async fn delete(&self, shard: u32, version: &Version) -> Result<(), KvError> {
        self.store.delete(&lease_key(shard), version).await
    }
}

fn lease_key(shard: u32) -> Key {
    Key::new(PARTITION, format!("{shard:02}"))
}

fn to_stored(item: StoredItem) -> Option<(u32, StoredLease)> {
    let shard = item.key.sort.parse().ok()?;
    // Leaving a damaged lease out would make the shard look as if it had never
    // been leased, and every attempt to take it would fail.
    let lease = decode(&item.attributes).unwrap_or_else(|| {
        tracing::warn!(shard, "a shard lease cannot be read; it counts as free");
        Lease {
            owner: String::new(),
            until: Timestamp::from_millis(0),
        }
    });
    Some((
        shard,
        StoredLease {
            lease,
            version: item.version,
        },
    ))
}

fn decode(attributes: &Attributes) -> Option<Lease> {
    let owner = attributes.get(attribute::LEASE_OWNER)?.as_str()?;
    let until = attributes.get(attribute::LEASE_UNTIL)?.as_integer()?;
    Some(Lease {
        owner: owner.to_owned(),
        until: Timestamp::from_millis(until),
    })
}

#[cfg(test)]
mod tests {
    use kv::MemoryStore;

    use super::*;
    use crate::repository::table_schema;
    use crate::test_support::seconds;

    fn lease(owner: &str) -> Lease {
        Lease {
            owner: owner.to_owned(),
            until: seconds(10),
        }
    }

    #[tokio::test]
    async fn a_lease_can_be_written_listed_and_deleted() {
        let repository = LeaseRepository::new(Arc::new(MemoryStore::new(table_schema("test"))));
        assert!(repository.list().await.unwrap().is_empty());

        let first = repository.put(3, &lease("a"), None).await.unwrap();
        assert_eq!(
            repository.put(3, &lease("b"), None).await,
            Err(KvError::Conflict)
        );
        let second = repository.put(3, &lease("b"), Some(&first)).await.unwrap();

        let listed = repository.list().await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[&3].lease, lease("b"));
        assert_eq!(listed[&3].version, second);

        assert_eq!(repository.delete(3, &first).await, Err(KvError::Conflict));
        repository.delete(3, &second).await.unwrap();
        assert!(repository.list().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_damaged_lease_can_be_taken() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        store
            .put(&lease_key(3), Attributes::new(), Condition::Absent)
            .await
            .unwrap();
        let repository = LeaseRepository::new(store);
        let damaged = repository.list().await.unwrap().remove(&3).unwrap();
        assert_eq!(damaged.lease.until, seconds(0));
        repository
            .put(3, &lease("a"), Some(&damaged.version))
            .await
            .unwrap();
    }
}
