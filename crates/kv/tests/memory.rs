//! Checks the in-memory store: first what every store must do, and then what
//! only this one has, such as an index that lags for as long as a test wants.

#![expect(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, UNIX_EPOCH};

use kv::{Attributes, Condition, IndexEntry, IndexQuery, Key, KvStore, MemoryStore, conformance};

/// A clock that moves only when the test says so.
#[derive(Clone, Default)]
struct Seconds(Arc<AtomicU64>);

impl Seconds {
    fn set(&self, seconds: u64) {
        self.0.store(seconds, Ordering::Relaxed);
    }

    fn store(&self) -> MemoryStore {
        let seconds = self.0.clone();
        MemoryStore::new(conformance::schema("test"))
            .with_clock(move || UNIX_EPOCH + Duration::from_secs(seconds.load(Ordering::Relaxed)))
    }
}

fn ranked(rank: i64) -> Attributes {
    Attributes::from([
        ("group".to_owned(), "g".into()),
        ("rank".to_owned(), rank.into()),
    ])
}

fn query_all() -> IndexQuery {
    IndexQuery {
        index: "by-rank".to_owned(),
        partition: "g".into(),
        up_to: 100.into(),
        limit: 10,
        cursor: None,
    }
}

async fn entries(store: &MemoryStore) -> Vec<IndexEntry> {
    store.query_index(&query_all()).await.unwrap().entries
}

#[tokio::test]
async fn conforms() {
    conformance::check_all(&MemoryStore::new(conformance::schema("test"))).await;
}

#[tokio::test]
async fn conforms_with_a_lagging_index() {
    let store =
        MemoryStore::new(conformance::schema("test")).with_index_lag(Duration::from_millis(20));
    conformance::check_all(&store).await;
}

#[tokio::test]
async fn a_lagging_index_shows_old_state_until_the_lag_has_passed() {
    let clock = Seconds::default();
    let store = clock.store().with_index_lag(Duration::from_secs(5));
    let key = Key::new("p", "s");
    let entry = IndexEntry {
        key: key.clone(),
        sort: 1.into(),
        included: Attributes::new(),
    };
    let version = store.put(&key, ranked(1), Condition::Absent).await.unwrap();
    assert_eq!(entries(&store).await, vec![]);

    clock.set(5);
    assert_eq!(entries(&store).await, vec![entry.clone()]);

    store.delete(&key, &version).await.unwrap();
    assert_eq!(entries(&store).await, vec![entry.clone()]);
    assert_eq!(store.get(&key).await, Ok(None));

    clock.set(10);
    assert_eq!(entries(&store).await, vec![]);
}

#[tokio::test]
async fn later_writes_remove_expired_items() {
    let clock = Seconds::default();
    let store = clock.store();
    let key = Key::new("old", "s");
    let mut attributes = ranked(1);
    attributes.insert("expiresAt".to_owned(), 10.into());
    store
        .put(&key, attributes, Condition::Absent)
        .await
        .unwrap();

    clock.set(9);
    store
        .put(&Key::new("other", "1"), ranked(2), Condition::Absent)
        .await
        .unwrap();
    assert!(store.get(&key).await.unwrap().is_some());

    clock.set(10);
    store
        .put(&Key::new("other", "2"), ranked(3), Condition::Absent)
        .await
        .unwrap();
    assert_eq!(store.get(&key).await, Ok(None));
    assert_eq!(entries(&store).await.len(), 2);
}
