//! Lets a tenant say where it wants to be told of failures.
//!
//! The URL has to be one that events could go to as well, so the same rules hold for
//! it as for a target.

use std::sync::Arc;

use thiserror::Error;
use url::Url;

use crate::clock::Clock;
use crate::domain::{MessageSetting, Name};
use crate::random::Random;
use crate::storage::{MessageSettingStorage, StorageError, pick_shard};
use crate::targets::{TargetProblem, Targets};

/// How often a change is tried again when something else changes the setting at the
/// same moment.
const CHANGE_ATTEMPTS: u32 = 3;

/// The URLs that tenants have given, and the rules for them.
pub struct MessageSettings {
    storage: MessageSettingStorage,
    targets: Arc<Targets>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

#[derive(Debug, Error)]
pub enum MessageSettingError {
    #[error(transparent)]
    Target(#[from] TargetProblem),
    #[error("the tenant has no URL for failure messages")]
    NotFound,
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl MessageSettings {
    pub fn new(
        storage: MessageSettingStorage,
        targets: Arc<Targets>,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
    ) -> Self {
        Self {
            storage,
            targets,
            clock,
            random,
        }
    }

    /// Sends the messages of a tenant to `url` from now on. Repeating the call
    /// changes nothing.
    pub async fn set(
        &self,
        tenant: &Name,
        mut url: Url,
    ) -> Result<MessageSetting, MessageSettingError> {
        // It is never sent.
        url.set_fragment(None);
        if let Some(problem) = self.targets.problem_with(tenant, &url).await? {
            return Err(problem.into());
        }
        for _ in 0..CHANGE_ATTEMPTS {
            let current = self.storage.get(tenant).await?;
            let setting = match &current {
                Some(stored) if stored.setting.url == url => return Ok(stored.setting.clone()),
                Some(stored) => stored.setting.with_url(url.clone(), self.clock.now()),
                None => MessageSetting::new(url.clone(), self.clock.now()),
            };
            let shard = pick_shard(self.random.fraction());
            let current = current.as_ref();
            match self.storage.put(tenant, setting, current, shard).await {
                Err(StorageError::Conflict) => {}
                result => return Ok(result?.setting),
            }
        }
        Err(StorageError::Conflict.into())
    }

    /// Where the messages of a tenant go.
    pub async fn get(&self, tenant: &Name) -> Result<MessageSetting, MessageSettingError> {
        let stored = self.storage.get(tenant).await?;
        let stored = stored.ok_or(MessageSettingError::NotFound)?;
        Ok(stored.setting)
    }

    /// Ends the messages to a tenant. That it has none is no error, so that the call
    /// can be repeated.
    pub async fn remove(&self, tenant: &Name) -> Result<(), StorageError> {
        for _ in 0..CHANGE_ATTEMPTS {
            let Some(current) = self.storage.get(tenant).await? else {
                return Ok(());
            };
            match self.storage.remove(tenant, &current).await {
                Err(StorageError::Conflict) => {}
                result => return result,
            }
        }
        Err(StorageError::Conflict)
    }
}

#[cfg(test)]
mod tests {
    use kv::{KvStore, MemoryStore};

    use super::*;
    use crate::clock::TokioClock;
    use crate::storage::{Trouble, TroubledStore, table_schema};
    use crate::test_support::{name, seconds, test_targets};

    fn settings(store: Arc<dyn KvStore>, needs_registered_targets: bool) -> MessageSettings {
        MessageSettings::new(
            MessageSettingStorage::new(store.clone()),
            Arc::new(test_targets(store, needs_registered_targets)),
            Arc::new(TokioClock::starting_at(seconds(1000))),
            Arc::new(Random::from_seed(1)),
        )
    }

    fn new_store() -> Arc<MemoryStore> {
        Arc::new(MemoryStore::new(table_schema("test")))
    }

    fn url(path: &str) -> Url {
        format!("https://shop.example/{path}").parse().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn each_tenant_has_one_url() {
        let settings = settings(new_store(), false);
        let (acme, globex) = (name("acme"), name("globex"));
        let none = settings.get(&acme).await;
        assert!(matches!(none, Err(MessageSettingError::NotFound)));
        let first = settings.set(&acme, url("a#part")).await.unwrap();
        assert_eq!(first, MessageSetting::new(url("a"), seconds(1000)));
        tokio::time::advance(std::time::Duration::from_secs(60)).await;
        assert_eq!(settings.set(&acme, url("a")).await.unwrap(), first);
        let second = settings.set(&acme, url("b")).await.unwrap();
        assert_eq!((&second.url, second.created_at), (&url("b"), seconds(1000)));
        assert_eq!(settings.get(&acme).await.unwrap(), second);
        assert!(settings.get(&globex).await.is_err());
        for _ in 0..2 {
            settings.remove(&acme).await.unwrap();
            assert!(settings.get(&acme).await.is_err());
        }
    }

    #[tokio::test]
    async fn a_url_for_messages_has_to_be_confirmed_like_a_target() {
        let settings = settings(new_store(), true);
        let refused = settings.set(&name("acme"), url("a")).await;
        let Err(MessageSettingError::Target(problem)) = refused else {
            panic!("{refused:?}");
        };
        assert_eq!(problem, TargetProblem::NotRegistered);
    }

    #[tokio::test]
    async fn a_change_at_the_same_moment_is_no_problem() {
        let store = Arc::new(TroubledStore::new(new_store()));
        let settings = settings(store.clone(), false);
        for path in ["a", "b"] {
            store.set(Trouble::NextWriteConflicts);
            let set = settings.set(&name("acme"), url(path)).await.unwrap();
            assert_eq!(set.url, url(path));
        }
        store.set(Trouble::NextWriteConflicts);
        settings.remove(&name("acme")).await.unwrap();
        assert!(settings.get(&name("acme")).await.is_err());
    }
}
