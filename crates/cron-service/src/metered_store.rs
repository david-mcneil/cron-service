//! Measures how long calls to the store take and how they end.
//!
//! This wraps a store and is a store itself. All calls are measured this way,
//! without any code for it in the stores or in the code that calls them.

use std::sync::Arc;

use async_trait::async_trait;
use kv::{
    Attributes, Changes, Condition, IndexPage, IndexQuery, Key, KvError, KvStore, Page,
    PartitionQuery, StoredItem, Version,
};
use tokio::time::Instant;

use crate::metrics::Metrics;

/// Passes every call on to another store, and measures it.
pub struct MeteredStore {
    store: Arc<dyn KvStore>,
    metrics: Metrics,
}

impl MeteredStore {
    pub fn new(store: Arc<dyn KvStore>, metrics: Metrics) -> Self {
        Self { store, metrics }
    }

    async fn measure<T>(
        &self,
        operation: &'static str,
        call: impl Future<Output = Result<T, KvError>>,
    ) -> Result<T, KvError> {
        let started = Instant::now();
        let result = call.await;
        let outcome = match &result {
            Ok(_) => "ok",
            Err(KvError::Conflict) => "conflict",
            Err(KvError::Unavailable(_)) => "unavailable",
            Err(KvError::Invalid(_)) => "invalid",
        };
        self.metrics
            .store_call(operation, outcome, started.elapsed());
        result
    }
}

#[async_trait]
impl KvStore for MeteredStore {
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        self.measure("get", self.store.get(key)).await
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        self.measure("query", self.store.query(query)).await
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        self.measure("query_index", self.store.query_index(query))
            .await
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        self.measure("put", self.store.put(key, attributes, condition))
            .await
    }

    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        self.measure("update", self.store.update(key, changes, version))
            .await
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        self.measure("delete", self.store.delete(key, version))
            .await
    }
}

#[cfg(test)]
mod tests {
    use kv::MemoryStore;

    use super::*;
    use crate::storage::table_schema;

    #[tokio::test]
    async fn behaves_like_the_store_and_counts_its_calls() {
        let metrics = Metrics::new().unwrap();
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let store = MeteredStore::new(store, metrics.clone());
        let key = Key::new("a", "b");
        let put = || store.put(&key, Attributes::new(), Condition::Absent);
        assert!(put().await.is_ok());
        assert_eq!(put().await, Err(KvError::Conflict));

        let text = metrics.render().unwrap();
        for result in ["ok", "conflict"] {
            let count =
                format!(r#"cron_store_call_seconds_count{{operation="put",result="{result}"}} 1"#);
            assert!(text.contains(&count), "{text}");
        }
    }
}
