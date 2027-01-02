//! A store that can be made to fail in one chosen way, for the unit tests of the
//! modules that have to cope with it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use kv::{
    Attributes, Changes, Condition, IndexPage, IndexQuery, Key, KvError, KvStore, MemoryStore,
    Page, PartitionQuery, StoredItem, Version,
};

/// What is wrong with a [`TroubledStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trouble {
    None,
    /// As if the table was throttled.
    PutsFail,
    /// Reads of one item end without an answer after two seconds.
    GetsTimeOut,
    /// Those of a partition. Queries of an index work.
    QueriesFail,
    IndexQueriesFail,
    /// They find nothing yet, as if everything was written a moment ago.
    IndexesAreBehind,
    /// They are stored, and the caller does not hear of it.
    UpdatesLoseTheirAnswers,
    /// They never end.
    DeletesHang,
    /// As if somebody else had changed the item a moment before. Only the next put or
    /// delete.
    NextWriteConflicts,
}

/// A store with one kind of trouble at a time. The simulation of the dispatcher
/// has another one, with many kinds at random.
pub struct TroubledStore {
    store: Arc<MemoryStore>,
    trouble: Mutex<Trouble>,
}

impl TroubledStore {
    pub fn new(store: impl Into<Arc<MemoryStore>>) -> Self {
        Self {
            store: store.into(),
            trouble: Mutex::new(Trouble::None),
        }
    }

    pub fn set(&self, trouble: Trouble) {
        *self.trouble.lock().unwrap() = trouble;
    }

    fn refuse_if_changed(&self) -> Result<(), KvError> {
        if self.has(Trouble::NextWriteConflicts) {
            self.set(Trouble::None);
            return Err(KvError::Conflict);
        }
        Ok(())
    }

    fn has(&self, trouble: Trouble) -> bool {
        *self.trouble.lock().unwrap() == trouble
    }
}

#[async_trait]
impl KvStore for TroubledStore {
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        if self.has(Trouble::GetsTimeOut) {
            tokio::time::sleep(Duration::from_secs(2)).await;
            return Err(KvError::Unavailable("timeout".to_owned()));
        }
        self.store.get(key).await
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        if self.has(Trouble::QueriesFail) {
            return Err(KvError::Unavailable("throttled".to_owned()));
        }
        self.store.query(query).await
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        if self.has(Trouble::IndexQueriesFail) {
            return Err(KvError::Unavailable("throttled".to_owned()));
        }
        if self.has(Trouble::IndexesAreBehind) {
            return Ok(IndexPage {
                entries: Vec::new(),
                cursor: None,
            });
        }
        self.store.query_index(query).await
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        if self.has(Trouble::PutsFail) {
            return Err(KvError::Unavailable("throttled".to_owned()));
        }
        self.refuse_if_changed()?;
        self.store.put(key, attributes, condition).await
    }

    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        let updated = self.store.update(key, changes, version).await?;
        if self.has(Trouble::UpdatesLoseTheirAnswers) {
            return Err(KvError::Unavailable("the answer was lost".to_owned()));
        }
        Ok(updated)
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        if self.has(Trouble::DeletesHang) {
            std::future::pending::<()>().await;
        }
        self.refuse_if_changed()?;
        self.store.delete(key, version).await
    }
}
