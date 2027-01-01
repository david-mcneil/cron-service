//! Which API keys are valid, and which tenant each of them belongs to.
//!
//! Every server has all keys in memory, so checking one needs no call to the
//! store, and somebody who tries many keys costs little. The original is in the
//! store. Each server keeps reading it, in small parts and at a steady rate,
//! however many keys change.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use futures_util::future::try_join_all;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::clock::Clock;
use crate::domain::{ApiKey, KeyHash, Name};
use crate::random::Random;
use crate::storage::{AddKeyOutcome, ApiKeyStorage, KEY_PARTS, StorageError};

/// How long it takes to read all keys once. A key that was added or removed
/// through another server takes effect here within about this time.
const REFRESH_INTERVAL: Duration = Duration::from_secs(60);

pub struct ApiKeys {
    storage: ApiKeyStorage,
    parts: Vec<Part>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

#[derive(Default)]
struct Part {
    /// Is held from a read or write of the table until `tenants` shows it.
    /// Without this, a read that began before a key was added could remove the
    /// key again.
    changing: Mutex<()>,
    tenants: RwLock<HashMap<KeyHash, Name>>,
}

impl ApiKeys {
    /// Fails if any part cannot be read. A server that knows only some of the
    /// keys would turn away valid callers.
    pub async fn load(
        storage: ApiKeyStorage,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
    ) -> Result<Self, StorageError> {
        let keys = Self {
            storage,
            parts: (0..KEY_PARTS).map(|_| Part::default()).collect(),
            clock,
            random,
        };
        try_join_all((0..KEY_PARTS).map(|part| keys.refresh(part))).await?;
        Ok(keys)
    }

    /// Keeps the keys up to date until `stop` is canceled.
    ///
    /// If the table cannot be read, the keys stay as they are. Callers could do
    /// nothing without the table anyway.
    pub async fn run(self: Arc<Self>, stop: CancellationToken) {
        let refreshes = async {
            for part in (0..KEY_PARTS).cycle() {
                let pause = REFRESH_INTERVAL / u32::from(KEY_PARTS);
                tokio::time::sleep(self.random.around(pause)).await;
                if let Err(error) = self.refresh(part).await {
                    tracing::warn!(part, %error, "could not read the API keys");
                }
            }
        };
        stop.run_until_cancelled(refreshes).await;
    }

    /// The tenant that a key gives access to.
    pub fn tenant_of(&self, hash: &KeyHash) -> Option<Name> {
        let tenants = self.part_of(hash).tenants.read();
        let tenants = tenants.unwrap_or_else(PoisonError::into_inner);
        tenants.get(hash).cloned()
    }

    /// Whether this server accepts a key of the tenant.
    pub fn has_any(&self, tenant: &Name) -> bool {
        self.parts.iter().any(|part| {
            let tenants = part.tenants.read();
            let tenants = tenants.unwrap_or_else(PoisonError::into_inner);
            tenants.values().any(|owner| owner == tenant)
        })
    }

    /// Reads a key from the table.
    pub async fn get(&self, hash: &KeyHash) -> Result<Option<ApiKey>, StorageError> {
        self.storage.get(hash).await
    }

    /// Adds a key, which works on this server at once.
    pub async fn add(&self, hash: KeyHash, tenant: Name) -> Result<AddKeyOutcome, StorageError> {
        let part = self.part_of(&hash);
        let _changing = part.changing.lock().await;
        let key = ApiKey {
            hash,
            tenant,
            created_at: self.clock.now(),
        };
        let outcome = self.storage.add(&key).await?;
        if let AddKeyOutcome::Stored(key) = &outcome {
            part.change(|tenants| {
                tenants.insert(hash, key.tenant.clone());
            });
        }
        Ok(outcome)
    }

    /// Removes a key, which stops working on this server at once.
    pub async fn remove(&self, hash: &KeyHash) -> Result<(), StorageError> {
        let part = self.part_of(hash);
        let _changing = part.changing.lock().await;
        self.storage.remove(hash).await?;
        part.change(|tenants| {
            tenants.remove(hash);
        });
        Ok(())
    }

    /// Replaces a part with what the table has, or leaves it alone if not all
    /// of that can be read.
    async fn refresh(&self, number: u8) -> Result<(), StorageError> {
        let part = self.part(number);
        let _changing = part.changing.lock().await;
        let keys = self.storage.list(number).await?;
        let read = keys.into_iter().map(|key| (key.hash, key.tenant)).collect();
        part.change(|tenants| *tenants = read);
        Ok(())
    }

    fn part_of(&self, hash: &KeyHash) -> &Part {
        self.part(ApiKeyStorage::part_of(hash))
    }

    #[expect(clippy::indexing_slicing, reason = "there are `KEY_PARTS` parts")]
    fn part(&self, number: u8) -> &Part {
        &self.parts[usize::from(number)]
    }
}

impl Part {
    fn change(&self, change: impl FnOnce(&mut HashMap<KeyHash, Name>)) {
        change(&mut self.tenants.write().unwrap_or_else(PoisonError::into_inner));
    }
}

#[cfg(test)]
mod tests {
    use kv::{KvStore, MemoryStore};

    use super::*;
    use crate::clock::TokioClock;
    use crate::storage::table_schema;
    use crate::test_support::{name, seconds};

    async fn load(store: &Arc<MemoryStore>) -> Arc<ApiKeys> {
        let store: Arc<dyn KvStore> = store.clone();
        let clock = Arc::new(TokioClock::starting_at(seconds(0)));
        let random = Arc::new(Random::from_seed(1));
        let keys = ApiKeys::load(ApiKeyStorage::new(store), clock, random).await;
        Arc::new(keys.unwrap())
    }

    /// One server changes keys. It knows at once, a server that starts later
    /// knows from the start, and one that was running learns it in time.
    #[tokio::test(start_paused = true)]
    async fn changes_reach_every_server() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let (first, second) = (load(&store).await, load(&store).await);
        let stop = CancellationToken::new();
        let running = tokio::spawn(second.clone().run(stop.clone()));
        let hash = KeyHash::of("k");

        first.add(hash, name("acme")).await.unwrap();
        assert_eq!(first.tenant_of(&hash), Some(name("acme")));
        assert_eq!(load(&store).await.tenant_of(&hash), Some(name("acme")));
        assert_eq!(second.tenant_of(&hash), None);
        let one_round = REFRESH_INTERVAL.mul_f64(1.1);
        tokio::time::sleep(one_round).await;
        assert_eq!(second.tenant_of(&hash), Some(name("acme")));

        first.remove(&hash).await.unwrap();
        assert_eq!(first.tenant_of(&hash), None);
        tokio::time::sleep(one_round).await;
        assert_eq!(second.tenant_of(&hash), None);

        stop.cancel();
        running.await.unwrap();
    }

    /// A read that is in progress when a key is added must not undo that.
    #[tokio::test]
    async fn a_refresh_and_a_change_take_turns() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let keys = load(&store).await;
        let hash = KeyHash::of("k");
        let reading = keys.part_of(&hash).changing.lock().await;
        let mut adding = Box::pin(keys.add(hash, name("acme")));
        let early = futures_util::FutureExt::now_or_never(&mut adding);
        assert!(early.is_none());
        assert_eq!(keys.get(&hash).await, Ok(None));
        drop(reading);
        adding.await.unwrap();
        keys.refresh(ApiKeyStorage::part_of(&hash)).await.unwrap();
        assert_eq!(keys.tenant_of(&hash), Some(name("acme")));
    }

    #[tokio::test]
    async fn a_key_of_another_tenant_stays_with_it() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let keys = load(&store).await;
        let hash = KeyHash::of("k");
        keys.add(hash, name("acme")).await.unwrap();
        let outcome = keys.add(hash, name("globex")).await;
        assert_eq!(outcome, Ok(AddKeyOutcome::OtherTenant));
        assert_eq!(keys.tenant_of(&hash), Some(name("acme")));
    }
}
