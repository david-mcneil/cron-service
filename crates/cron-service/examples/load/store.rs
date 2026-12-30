//! A store in memory that behaves under load like DynamoDB: each call takes a
//! while, and a shard of the due index takes only so many writes per second.

use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use kv::{
    Attributes, Changes, Condition, IndexPage, IndexQuery, Key, KvError, KvStore, MemoryStore,
    Page, PartitionQuery, StoredItem, Version,
};

/// The attributes that decide where the due index lists an item.
const DUE_SHARD: &str = "dueShard";
const DUE_AT: &str = "dueAt";

pub struct SlowStore {
    inner: MemoryStore,
    call_time: Duration,
    /// The most index writes per second for each shard.
    shard_writes: Option<f64>,
    shards: Mutex<HashMap<i64, Allowance>>,
}

/// What is left of a shard's writes. It can save up those of one second.
struct Allowance {
    writes: f64,
    as_of: Instant,
}

impl SlowStore {
    pub fn new(inner: MemoryStore, call_time: Duration, shard_writes: Option<f64>) -> Self {
        Self {
            inner,
            call_time,
            shard_writes,
            shards: Mutex::default(),
        }
    }

    /// Takes `writes` from the allowance of a shard, or refuses the call as
    /// DynamoDB does.
    fn use_shard(&self, shard: Option<i64>, writes: f64) -> Result<(), KvError> {
        let (Some(limit), Some(shard)) = (self.shard_writes, shard) else {
            return Ok(());
        };
        let now = Instant::now();
        let mut shards = self.shards.lock().unwrap_or_else(PoisonError::into_inner);
        let allowance = shards.entry(shard).or_insert(Allowance {
            writes: limit,
            as_of: now,
        });
        let gained = now.duration_since(allowance.as_of).as_secs_f64() * limit;
        allowance.writes = (allowance.writes + gained).min(limit);
        allowance.as_of = now;
        if allowance.writes < writes {
            return Err(KvError::Unavailable("the shard has too many writes".into()));
        }
        allowance.writes -= writes;
        Ok(())
    }
}

fn shard_of(attributes: &Attributes) -> Option<i64> {
    attributes.get(DUE_SHARD)?.as_integer()
}

#[async_trait]
impl KvStore for SlowStore {
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        tokio::time::sleep(self.call_time).await;
        self.inner.get(key).await
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        tokio::time::sleep(self.call_time).await;
        self.inner.query(query).await
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        tokio::time::sleep(self.call_time).await;
        self.inner.query_index(query).await
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        tokio::time::sleep(self.call_time).await;
        self.use_shard(shard_of(&attributes), 1.0)?;
        self.inner.put(key, attributes, condition).await
    }

    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        tokio::time::sleep(self.call_time).await;
        if let Some(new) = changes.get(DUE_AT) {
            let item = self.inner.get(key).await?;
            let shard = item.and_then(|item| shard_of(&item.attributes));
            // The old entry goes, and a new one comes unless the schedule has
            // finished.
            self.use_shard(shard, if new.is_some() { 2.0 } else { 1.0 })?;
        }
        self.inner.update(key, changes, version).await
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        tokio::time::sleep(self.call_time).await;
        self.inner.delete(key, version).await
    }
}
