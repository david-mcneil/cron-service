use std::collections::BTreeMap;
use std::sync::Arc;

use kv::{Attributes, Condition, Key, KvStore, PartitionQuery, StoredItem, Version};

use super::{RepositoryError, attribute, to_attributes};
use crate::domain::{ServerId, Timestamp};

/// Everything that servers tell each other is in one partition, so that a
/// single query reads it all.
const PARTITION: &str = "servers";
const SHARD_PREFIX: &str = "shard#";
const SERVER_PREFIX: &str = "server#";

/// A server's claim on polling one shard, which ends by itself at `until`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lease {
    pub owner: ServerId,
    pub until: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredLease {
    pub lease: Lease,
    pub version: Version,
}

/// A server's entry in the list of running servers. After `until`, the server
/// counts as crashed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Presence {
    pub since: Timestamp,
    pub until: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredPresence {
    pub presence: Presence,
    pub version: Version,
}

/// What all servers have written.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Leases {
    /// By shard. Shards that nobody has a lease on may be missing.
    pub shards: BTreeMap<u32, StoredLease>,
    /// By server ID. Servers that have crashed may still be here.
    pub servers: BTreeMap<ServerId, StoredPresence>,
}

pub struct LeaseRepository {
    store: Arc<dyn KvStore>,
}

impl LeaseRepository {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self { store }
    }

    pub async fn list(&self) -> Result<Leases, RepositoryError> {
        let mut leases = Leases::default();
        let mut query = PartitionQuery {
            partition: PARTITION.to_owned(),
            // As much as a store allows, because this runs before every renewal
            // and the pages have to be read one after another.
            limit: 1000,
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
    ) -> Result<Version, RepositoryError> {
        let attributes = to_attributes([
            (attribute::LEASE_OWNER, lease.owner.as_str().into()),
            (attribute::LEASE_UNTIL, lease.until.as_millis().into()),
        ]);
        self.put(&shard_key(shard), attributes, current).await
    }

    /// Adds a server to the list of running servers, or renews its entry.
    pub async fn put_server(
        &self,
        id: &ServerId,
        presence: &Presence,
        current: Option<&Version>,
    ) -> Result<Version, RepositoryError> {
        let attributes = to_attributes([
            (attribute::RUNNING_SINCE, presence.since.as_millis().into()),
            (attribute::LEASE_UNTIL, presence.until.as_millis().into()),
        ]);
        self.put(&server_key(id), attributes, current).await
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        current: Option<&Version>,
    ) -> Result<Version, RepositoryError> {
        let condition = match current {
            Some(version) => Condition::Unchanged(version.clone()),
            None => Condition::Absent,
        };
        Ok(self.store.put(key, attributes, condition).await?)
    }

    /// Gives up a shard, so that another server can take it at once.
    pub async fn delete_shard(&self, shard: u32, version: &Version) -> Result<(), RepositoryError> {
        Ok(self.store.delete(&shard_key(shard), version).await?)
    }

    /// Removes the entry of a server that has stopped or crashed.
    pub async fn delete_server(
        &self,
        id: &ServerId,
        version: &Version,
    ) -> Result<(), RepositoryError> {
        Ok(self.store.delete(&server_key(id), version).await?)
    }
}

impl Leases {
    fn add(&mut self, item: StoredItem) {
        let sort = item.key.sort.as_str();
        let version = item.version;
        if let Some(id) = sort.strip_prefix(SERVER_PREFIX) {
            // A damaged entry counts as one that ran out long ago, which other
            // servers remove.
            let long_ago = Timestamp::from_millis(0);
            let presence = decode_presence(&item.attributes).unwrap_or(Presence {
                since: long_ago,
                until: long_ago,
            });
            self.servers
                .insert(id.to_owned().into(), StoredPresence { presence, version });
        } else if let Some(shard) = sort
            .strip_prefix(SHARD_PREFIX)
            .and_then(|shard| shard.parse().ok())
        {
            // Leaving a damaged lease out would make the shard look as if it
            // had never been leased, and every attempt to take it would fail.
            let lease = decode_lease(&item.attributes).unwrap_or_else(|| {
                tracing::warn!(shard, "a shard lease cannot be read; it counts as free");
                Lease {
                    owner: String::new().into(),
                    until: Timestamp::from_millis(0),
                }
            });
            self.shards.insert(shard, StoredLease { lease, version });
        }
    }
}

fn shard_key(shard: u32) -> Key {
    Key::new(PARTITION, format!("{SHARD_PREFIX}{shard:02}"))
}

fn server_key(id: &ServerId) -> Key {
    Key::new(PARTITION, format!("{SERVER_PREFIX}{id}"))
}

fn decode_presence(attributes: &Attributes) -> Option<Presence> {
    let since = attributes.get(attribute::RUNNING_SINCE)?.as_integer()?;
    let until = attributes.get(attribute::LEASE_UNTIL)?.as_integer()?;
    Some(Presence {
        since: Timestamp::from_millis(since),
        until: Timestamp::from_millis(until),
    })
}

fn decode_lease(attributes: &Attributes) -> Option<Lease> {
    let owner = attributes.get(attribute::LEASE_OWNER)?.as_str()?;
    let until = attributes.get(attribute::LEASE_UNTIL)?.as_integer()?;
    Some(Lease {
        owner: owner.to_owned().into(),
        until: Timestamp::from_millis(until),
    })
}

#[cfg(test)]
mod tests {
    use kv::MemoryStore;

    use super::*;
    use crate::repository::table_schema;
    use crate::test_support::seconds;

    fn server(id: &str) -> ServerId {
        id.to_owned().into()
    }

    fn lease(owner: &str) -> Lease {
        Lease {
            owner: server(owner),
            until: seconds(10),
        }
    }

    fn new_repository() -> (Arc<MemoryStore>, LeaseRepository) {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        (store.clone(), LeaseRepository::new(store))
    }

    #[tokio::test]
    async fn a_lease_can_be_written_listed_and_deleted() {
        let (_, repository) = new_repository();
        assert_eq!(repository.list().await.unwrap(), Leases::default());

        let first = repository.put_shard(3, &lease("a"), None).await.unwrap();
        assert_eq!(
            repository.put_shard(3, &lease("b"), None).await,
            Err(RepositoryError::Conflict)
        );
        let second = repository
            .put_shard(3, &lease("b"), Some(&first))
            .await
            .unwrap();

        let listed = repository.list().await.unwrap();
        assert_eq!(listed.shards.len(), 1);
        assert_eq!(listed.shards[&3].lease, lease("b"));
        assert_eq!(listed.shards[&3].version, second);
        assert!(listed.servers.is_empty());

        assert_eq!(
            repository.delete_shard(3, &first).await,
            Err(RepositoryError::Conflict)
        );
        repository.delete_shard(3, &second).await.unwrap();
        assert_eq!(repository.list().await.unwrap(), Leases::default());
    }

    fn presence(until: i64) -> Presence {
        Presence {
            since: seconds(1),
            until: seconds(until),
        }
    }

    #[tokio::test]
    async fn a_server_can_be_added_renewed_and_removed() {
        let (_, repository) = new_repository();
        let first = repository
            .put_server(&server("a"), &presence(10), None)
            .await
            .unwrap();
        let second = repository
            .put_server(&server("a"), &presence(20), Some(&first))
            .await
            .unwrap();
        let listed = repository.list().await.unwrap();
        assert!(listed.shards.is_empty());
        assert_eq!(listed.servers[&server("a")].presence, presence(20));
        assert_eq!(listed.servers[&server("a")].version, second);

        repository
            .delete_server(&server("a"), &second)
            .await
            .unwrap();
        assert_eq!(repository.list().await.unwrap(), Leases::default());
    }

    #[tokio::test]
    async fn lists_more_servers_than_fit_on_a_page() {
        let (_, repository) = new_repository();
        for id in 0..1001 {
            let id = server(&format!("s{id}"));
            repository
                .put_server(&id, &presence(10), None)
                .await
                .unwrap();
        }
        assert_eq!(repository.list().await.unwrap().servers.len(), 1001);
    }

    #[tokio::test]
    async fn a_damaged_server_entry_counts_as_run_out() {
        let (store, repository) = new_repository();
        store
            .put(
                &server_key(&server("a")),
                Attributes::new(),
                Condition::Absent,
            )
            .await
            .unwrap();
        let listed = repository.list().await.unwrap();
        assert_eq!(listed.servers[&server("a")].presence.until, seconds(0));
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
