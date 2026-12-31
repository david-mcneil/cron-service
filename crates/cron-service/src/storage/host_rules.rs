//! Stores the operator's rules for hosts.
//!
//! This is the original. [`crate::host_rules`] keeps a copy in memory, which is
//! what a URL is checked against.

use std::sync::Arc;

use kv::{Condition, Key, KvStore, PartitionQuery, StoredItem};

use super::encoding::unreadable;
use super::guard::GuardedStore;
use super::keys::{self, Kind, hash_of};
use super::{StorageError, attribute, to_attributes};
use crate::domain::{Host, HostAccess, HostRule, Timestamp};

const ALLOWED: &str = "allowed";
const BLOCKED: &str = "blocked";

/// Stores the rules for hosts.
pub struct HostRuleStorage {
    store: GuardedStore,
}

impl HostRuleStorage {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self {
            store: GuardedStore::new(store),
        }
    }

    /// Reads the rules for all hosts, which every server keeps in memory.
    pub async fn list(&self) -> Result<Vec<HostRule>, StorageError> {
        let mut rules = Vec::new();
        let mut query = PartitionQuery {
            partition: partition(),
            limit: 1000,
            cursor: None,
        };
        loop {
            let page = self.store.query(&query).await?;
            for item in page.items {
                match decode(&item) {
                    Ok(rule) => rules.push(rule),
                    // The other rules still have to be followed.
                    Err(error) => tracing::error!(%error, "left out a rule for a host"),
                }
            }
            match page.cursor {
                Some(cursor) => query.cursor = Some(cursor),
                None => return Ok(rules),
            }
        }
    }

    /// Stores a rule in place of the one that the host may have.
    pub async fn put(&self, rule: &HostRule) -> Result<(), StorageError> {
        let key = key_of(&rule.host);
        let condition = match self.store.get(&key).await? {
            Some(item) => Condition::Unchanged(item.version),
            None => Condition::Absent,
        };
        let access = match rule.access {
            HostAccess::Allowed => ALLOWED,
            HostAccess::Blocked => BLOCKED,
        };
        let attributes = to_attributes([
            (attribute::HOST, rule.host.as_str().into()),
            (attribute::HOST_ACCESS, access.into()),
            (attribute::CREATED_AT, rule.created_at.as_millis().into()),
        ]);
        self.store.put(&key, attributes, condition).await?;
        Ok(())
    }

    /// Deletes the rule for a host. That there is none is no error, so that the
    /// call can be repeated.
    pub async fn remove(&self, host: &Host) -> Result<(), StorageError> {
        let key = key_of(host);
        if let Some(item) = self.store.get(&key).await? {
            self.store.delete(&key, &item.version).await?;
        }
        Ok(())
    }
}

/// All rules are in one partition. Only operators add them, and every server
/// reads all of them once a minute.
fn partition() -> String {
    keys::partition(Kind::HostRule, [])
}

fn key_of(host: &Host) -> Key {
    Key::new(partition(), hash_of(host.as_str()))
}

/// Whatever is wrong with a rule, its host is blocked. Leaving the rule out would
/// let events go to a host that an operator may have blocked.
fn decode(item: &StoredItem) -> Result<HostRule, StorageError> {
    let text = |name| item.attributes.get(name).and_then(|value| value.as_str());
    let host = text(attribute::HOST).and_then(|host| host.try_into().ok());
    let host = host.ok_or_else(|| unreadable(item, "it does not name a host".to_owned()))?;
    let access = match text(attribute::HOST_ACCESS) {
        Some(ALLOWED) => HostAccess::Allowed,
        Some(BLOCKED) => HostAccess::Blocked,
        other => {
            tracing::error!(%host, access = other, "blocked a host whose rule cannot be read");
            HostAccess::Blocked
        }
    };
    let created_at = item.attributes.get(attribute::CREATED_AT);
    let created_at = created_at.and_then(|value| value.as_integer());
    Ok(HostRule {
        host,
        access,
        // Is only for people to see.
        created_at: Timestamp::from_millis(created_at.unwrap_or(0)),
    })
}

#[cfg(test)]
mod tests {
    use kv::{Attributes, MemoryStore};

    use super::*;
    use crate::storage::table_schema;
    use crate::test_support::seconds;

    /// A rule without a host must not keep the others from being followed. One
    /// with a host has to be followed as far as possible.
    #[tokio::test]
    async fn a_damaged_rule_blocks_its_host() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let storage = HostRuleStorage::new(store.clone());
        let damaged = Key::new(partition(), "0");
        let put = store.put(&damaged, Attributes::new(), Condition::Absent);
        put.await.unwrap();
        let rule = HostRule {
            host: "example.com".try_into().unwrap(),
            access: HostAccess::Blocked,
            created_at: seconds(1),
        };
        storage.put(&rule).await.unwrap();
        assert_eq!(storage.list().await, Ok(vec![rule.clone()]));

        let key = key_of(&rule.host);
        for access in [None, Some("limited")] {
            let item = store.get(&key).await.unwrap().unwrap();
            let host = (attribute::HOST.to_owned(), "example.com".into());
            let mut attributes = Attributes::from([host]);
            if let Some(access) = access {
                attributes.insert(attribute::HOST_ACCESS.to_owned(), access.into());
            }
            let current = Condition::Unchanged(item.version);
            store.put(&key, attributes, current).await.unwrap();
            let rules = storage.list().await.unwrap();
            let read: Vec<_> = rules.iter().map(|rule| (&rule.host, rule.access)).collect();
            assert_eq!(read, [(&rule.host, HostAccess::Blocked)]);
        }
    }
}
