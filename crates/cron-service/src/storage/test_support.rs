//! Helpers for the tests of the storage module.

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use kv::{Condition, Key, KvStore, MemoryStore};

use super::keys::schedule_key;
use super::{ScheduleStorage, StoredSchedule, table_schema};
use crate::domain::{Progress, Schedule, Transition};
use crate::test_support::{seconds, test_schedule};

pub const RETENTION: Duration = Duration::from_secs(100);

/// The length of an input that no schedule keeps in its own item.
pub const LONG: usize = 2000;

pub fn new_storage() -> (Arc<MemoryStore>, ScheduleStorage) {
    // The store never deletes anything, so the storage has to notice
    // expired items itself.
    let store = Arc::new(MemoryStore::new(table_schema("test")).with_clock(|| UNIX_EPOCH));
    (store.clone(), ScheduleStorage::new(store, RETENTION))
}

pub fn key(schedule: &Schedule) -> Key {
    schedule_key(&schedule.tenant, &schedule.name)
}

pub async fn get(storage: &ScheduleStorage, name: &str, now: i64) -> Option<StoredSchedule> {
    let schedule = test_schedule(name);
    storage
        .get(&schedule.tenant, &schedule.name, seconds(now))
        .await
        .unwrap()
}

pub fn canceled(name: &str, at: i64) -> Progress {
    test_schedule(name)
        .apply(Transition::Cancel, seconds(at))
        .unwrap()
        .progress
}

/// Changes one attribute of a stored schedule behind the storage's back.
pub async fn overwrite(store: &MemoryStore, schedule: &Schedule, name: &str, value: kv::Value) {
    let mut item = store.get(&key(schedule)).await.unwrap().unwrap();
    item.attributes.insert(name.to_owned(), value);
    let condition = Condition::Unchanged(item.version);
    store
        .put(&item.key, item.attributes, condition)
        .await
        .unwrap();
}

pub fn with_large_input(name: &str) -> Schedule {
    let mut schedule = test_schedule(name);
    schedule.request.target.input = "x".repeat(LONG);
    schedule
}
