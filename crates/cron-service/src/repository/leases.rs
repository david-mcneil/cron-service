use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kv::{Attributes, Condition, Key, KvError, KvStore, PartitionQuery, StoredItem, Version};

use super::{SHARD_COUNT, attribute};
use crate::domain::Timestamp;

/// Everything that workers tell each other is in one partition, so that a
/// single query reads it all.
const PARTITION: &str = "workers";
const SHARD_PREFIX: &str = "shard#";
const WORKER_PREFIX: &str = "worker#";

/// How long the entry of a crashed worker is kept. It has no effect once it
/// has run out, and other workers may still be comparing it with their clocks.
const WORKER_ENTRY_MARGIN: Duration = Duration::from_secs(60 * 60);

/// Something that belongs to a worker and ends by itself at `until`: the right
/// to poll a shard, or the worker's entry in the list of running workers.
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

/// What all workers have written.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Leases {
    /// By shard. Shards that nobody has a lease on may be missing.
    pub shards: BTreeMap<u32, StoredLease>,
    /// By worker ID. Workers that have crashed may still be here.
    pub workers: BTreeMap<String, StoredLease>,
}

pub struct LeaseRepository {
    store: Arc<dyn KvStore>,
}

impl LeaseRepository {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self { store }
    }

    pub async fn list(&self) -> Result<Leases, KvError> {
        let mut leases = Leases::default();
        let mut query = PartitionQuery {
            partition: PARTITION.to_owned(),
            // Room for all shards and as many workers, so that one page is
            // normally enough. This runs before every renewal.
            limit: 2 * SHARD_COUNT as usize + 1,
            cursor: None,
        };
        loop {
            let page = self.store.query(&query).await?;
            for item in page.items {
                leases.add(item);
            }
            match page.cursor {
                Some(cursor) => query.cursor = Some(cursor),
                None => return Ok(leases),
            }
        }
    }

    /// Writes a shard lease, provided it has not changed since `current` was
    /// read.
    pub async fn put_shard(
        &self,
        shard: u32,
        lease: &Lease,
        current: Option<&Version>,
    ) -> Result<Version, KvError> {
        self.put(&shard_key(shard), encode(lease), current).await
    }

    /// Adds a worker to the list of running workers, or renews its entry.
    pub async fn put_worker(
        &self,
        entry: &Lease,
        current: Option<&Version>,
    ) -> Result<Version, KvError> {
        let mut attributes = encode(entry);
        // A crashed worker cannot remove its entry, so the store does.
        let expires_at = entry.until.plus(WORKER_ENTRY_MARGIN).as_seconds();
        attributes.insert(attribute::EXPIRES_AT.to_owned(), expires_at.into());
        self.put(&worker_key(&entry.owner), attributes, current)
            .await
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        current: Option<&Version>,
    ) -> Result<Version, KvError> {
        let condition = match current {
            Some(version) => Condition::Unchanged(version.clone()),
            None => Condition::Absent,
        };
        self.store.put(key, attributes, condition).await
    }

    /// Gives up a shard, so that another worker can take it at once.
    pub async fn delete_shard(&self, shard: u32, version: &Version) -> Result<(), KvError> {
        self.store.delete(&shard_key(shard), version).await
    }

    /// Tells the other workers that this one has stopped.
    pub async fn delete_worker(&self, id: &str, version: &Version) -> Result<(), KvError> {
        self.store.delete(&worker_key(id), version).await
    }
}

impl Leases {
    fn add(&mut self, item: StoredItem) {
        let sort = item.key.sort.as_str();
        let lease = decode(&item.attributes);
        if let Some(id) = sort.strip_prefix(WORKER_PREFIX) {
            // A damaged entry says nothing about a running worker.
            if let Some(lease) = lease {
                let version = item.version;
                self.workers
                    .insert(id.to_owned(), StoredLease { lease, version });
            }
        } else if let Some(shard) = sort
            .strip_prefix(SHARD_PREFIX)
            .and_then(|shard| shard.parse().ok())
        {
            // Leaving a damaged lease out would make the shard look as if it
            // had never been leased, and every attempt to take it would fail.
            let lease = lease.unwrap_or_else(|| {
                tracing::warn!(shard, "a shard lease cannot be read; it counts as free");
                Lease {
                    owner: String::new(),
                    until: Timestamp::from_millis(0),
                }
            });
            let version = item.version;
            self.shards.insert(shard, StoredLease { lease, version });
        }
    }
}

fn shard_key(shard: u32) -> Key {
    Key::new(PARTITION, format!("{SHARD_PREFIX}{shard:02}"))
}

fn worker_key(id: &str) -> Key {
    Key::new(PARTITION, format!("{WORKER_PREFIX}{id}"))
}

fn encode(lease: &Lease) -> Attributes {
    Attributes::from([
        (
            attribute::LEASE_OWNER.to_owned(),
            lease.owner.as_str().into(),
        ),
        (
            attribute::LEASE_UNTIL.to_owned(),
            lease.until.as_millis().into(),
        ),
    ])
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

    fn new_repository() -> (Arc<MemoryStore>, LeaseRepository) {
        let store = MemoryStore::new(table_schema("test"));
        let store = Arc::new(store.with_clock(|| std::time::UNIX_EPOCH));
        (store.clone(), LeaseRepository::new(store))
    }

    #[tokio::test]
    async fn a_lease_can_be_written_listed_and_deleted() {
        let (_, repository) = new_repository();
        assert_eq!(repository.list().await.unwrap(), Leases::default());

        let first = repository.put_shard(3, &lease("a"), None).await.unwrap();
        assert_eq!(
            repository.put_shard(3, &lease("b"), None).await,
            Err(KvError::Conflict)
        );
        let second = repository
            .put_shard(3, &lease("b"), Some(&first))
            .await
            .unwrap();

        let listed = repository.list().await.unwrap();
        assert_eq!(listed.shards.len(), 1);
        assert_eq!(listed.shards[&3].lease, lease("b"));
        assert_eq!(listed.shards[&3].version, second);
        assert!(listed.workers.is_empty());

        assert_eq!(
            repository.delete_shard(3, &first).await,
            Err(KvError::Conflict)
        );
        repository.delete_shard(3, &second).await.unwrap();
        assert_eq!(repository.list().await.unwrap(), Leases::default());
    }

    #[tokio::test]
    async fn a_worker_can_be_added_renewed_and_removed() {
        let (store, repository) = new_repository();
        let first = repository.put_worker(&lease("a"), None).await.unwrap();
        let second = repository
            .put_worker(&lease("a"), Some(&first))
            .await
            .unwrap();
        let listed = repository.list().await.unwrap();
        assert!(listed.shards.is_empty());
        assert_eq!(listed.workers["a"].lease, lease("a"));
        assert_eq!(listed.workers["a"].version, second);

        // What a crashed worker leaves behind does not stay for ever.
        let item = store.get(&worker_key("a")).await.unwrap().unwrap();
        assert!(item.attributes.contains_key(attribute::EXPIRES_AT));

        repository.delete_worker("a", &second).await.unwrap();
        assert_eq!(repository.list().await.unwrap(), Leases::default());
    }

    #[tokio::test]
    async fn lists_more_workers_than_fit_on_a_page() {
        let (_, repository) = new_repository();
        for id in 0..100 {
            let entry = lease(&format!("w{id}"));
            repository.put_worker(&entry, None).await.unwrap();
        }
        assert_eq!(repository.list().await.unwrap().workers.len(), 100);
    }

    #[tokio::test]
    async fn a_damaged_lease_can_be_taken() {
        let (store, repository) = new_repository();
        store
            .put(&shard_key(3), Attributes::new(), Condition::Absent)
            .await
            .unwrap();
        let damaged = repository.list().await.unwrap().shards.remove(&3).unwrap();
        assert_eq!(damaged.lease.until, seconds(0));
        repository
            .put_shard(3, &lease("a"), Some(&damaged.version))
            .await
            .unwrap();
    }
}
