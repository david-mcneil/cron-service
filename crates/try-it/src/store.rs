//! The store that the servers of the page share. The page can make it slow or
//! have every call fail, to show what the service does then.
//!
//! Each server uses it through a [`Connection`] of its own, which counts the calls.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

use async_trait::async_trait;
use kv::{
    Attributes, Changes, Condition, IndexPage, IndexQuery, Key, KvError, KvStore, MemoryStore,
    Page, PartitionQuery, StoredItem, Version,
};
use serde::{Deserialize, Serialize};

/// How the store answers the servers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreBehaviour {
    #[default]
    Works,
    /// Every call takes much longer than usual.
    Slow,
    /// Every call fails, as when nothing answers in time.
    Fails,
}

const SLOW_CALL: Duration = Duration::from_millis(400);

/// What a server that does not reach its store waits for each call.
const FAILED_CALL: Duration = Duration::from_millis(500);

pub struct SharedStore {
    store: Arc<MemoryStore>,
    behaviour: Mutex<StoreBehaviour>,
}

impl SharedStore {
    pub fn new(store: MemoryStore) -> Self {
        Self {
            store: Arc::new(store),
            behaviour: Mutex::default(),
        }
    }

    pub fn set_behaviour(&self, behaviour: StoreBehaviour) {
        *self
            .behaviour
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = behaviour;
    }

    pub fn behaviour(&self) -> StoreBehaviour {
        *self
            .behaviour
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// For the page itself, which can always see what is stored.
    pub fn always_working(&self) -> Arc<MemoryStore> {
        self.store.clone()
    }
}

/// How one server uses the store.
pub struct Connection {
    store: Arc<SharedStore>,
    reads: AtomicU64,
    writes: AtomicU64,
}

impl Connection {
    pub fn new(store: Arc<SharedStore>) -> Self {
        Self {
            store,
            reads: AtomicU64::new(0),
            writes: AtomicU64::new(0),
        }
    }

    /// How many calls the server has made so far: reads and writes.
    pub fn calls(&self) -> (u64, u64) {
        (self.reads.load(Relaxed), self.writes.load(Relaxed))
    }

    /// Counts a call and returns the store, once the call may go on.
    async fn call(&self, counter: &AtomicU64) -> Result<&MemoryStore, KvError> {
        counter.fetch_add(1, Relaxed);
        match self.store.behaviour() {
            StoreBehaviour::Works => {}
            StoreBehaviour::Slow => tokio::time::sleep(SLOW_CALL).await,
            StoreBehaviour::Fails => {
                tokio::time::sleep(FAILED_CALL).await;
                return Err(KvError::Unavailable("the page makes it fail".to_owned()));
            }
        }
        Ok(&self.store.store)
    }
}

#[async_trait]
impl KvStore for Connection {
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        self.call(&self.reads).await?.get(key).await
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        self.call(&self.reads).await?.query(query).await
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        self.call(&self.reads).await?.query_index(query).await
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        let store = self.call(&self.writes).await?;
        store.put(key, attributes, condition).await
    }

    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        let store = self.call(&self.writes).await?;
        store.update(key, changes, version).await
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        self.call(&self.writes).await?.delete(key, version).await
    }
}
