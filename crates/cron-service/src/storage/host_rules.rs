use std::sync::Arc;

use kv::{Condition, Key, KvStore, PartitionQuery, StoredItem};

use super::encoding::unreadable;
use super::keys::hash_of;
use super::{StorageError, attribute, to_attributes};
use crate::domain::{Host, HostAccess, HostRule, Timestamp};

/// All rules are in one partition. Only operators add them, and every server
/// reads all of them once a minute.
const PARTITION: &str = "hosts";

const ALLOWED: &str = "allowed";
const BLOCKED: &str = "blocked";

/// Stores the rules for hosts.
pub struct HostRuleStorage {
    store: Arc<dyn KvStore>,
}

impl HostRuleStorage {
    pub fn new(store: Arc<dyn KvStore>) -> Self {
        Self { store }
    }

    pub async fn list(&self) -> Result<Vec<HostRule>, StorageError> {
        let mut rules = Vec::new();
        let mut query = PartitionQuery {
            partition: PARTITION.to_owned(),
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

fn key_of(host: &Host) -> Key {
    Key::new(PARTITION, hash_of(host.as_str()))
}

fn decode(item: &StoredItem) -> Result<HostRule, StorageError> {
    let text = |name| item.attributes.get(name).and_then(|value| value.as_str());
    let host = text(attribute::HOST).and_then(|host| host.try_into().ok());
    let access = match text(attribute::HOST_ACCESS) {
        Some(ALLOWED) => Some(HostAccess::Allowed),
        Some(BLOCKED) => Some(HostAccess::Blocked),
        _ => None,
    };
    let created_at = item.attributes.get(attribute::CREATED_AT);
    let created_at = created_at.and_then(|value| value.as_integer());
    match (host, access, created_at) {
        (Some(host), Some(access), Some(created_at)) => Ok(HostRule {
            host,
            access,
            created_at: Timestamp::from_millis(created_at),
        }),
        _ => Err(unreadable(item, "it is not a rule for a host".to_owned())),
    }
}

#[cfg(test)]
mod tests {
    use kv::{Attributes, MemoryStore};

    use super::*;
    use crate::storage::table_schema;
    use crate::test_support::seconds;

    /// A rule that cannot be read must not keep the others from being followed.
    #[tokio::test]
    async fn a_damaged_rule_is_left_out() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let storage = HostRuleStorage::new(store.clone());
        let damaged = Key::new(PARTITION, "0");
        let put = store.put(&damaged, Attributes::new(), Condition::Absent);
        put.await.unwrap();
        let rule = HostRule {
            host: "example.com".try_into().unwrap(),
            access: HostAccess::Blocked,
            created_at: seconds(1),
        };
        storage.put(&rule).await.unwrap();
        assert_eq!(storage.list().await, Ok(vec![rule]));
    }
}
