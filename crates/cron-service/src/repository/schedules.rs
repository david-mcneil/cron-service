use std::sync::Arc;
use std::time::Duration;

use kv::{Attributes, Condition, IndexQuery, Key, KvError, KvStore, StoredItem, Version};
use thiserror::Error;

use super::{DUE_INDEX, SHARD_COUNT, attribute};
use crate::domain::{Name, Schedule, State, Timestamp};

const SORT_KEY: &str = "schedule";

/// How long an unreadable item is kept out of the way before workers try to
/// read it again.
const UNREADABLE_DELAY: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RepositoryError {
    #[error(transparent)]
    Store(#[from] KvError),
    /// The stored data is damaged, or was written by a newer version.
    #[error("the stored schedule {key:?} cannot be read: {reason}")]
    Unreadable { key: Key, reason: String },
}

pub struct ScheduleRepository {
    store: Arc<dyn KvStore>,
    /// How long a finished schedule can still be read. Its name stays taken
    /// for as long, so that a late repeat of the create call cannot bring back
    /// a schedule that has been delivered or cancelled.
    retention: Duration,
}

/// A schedule together with the version it was read at.
#[derive(Debug, Clone)]
pub struct StoredSchedule {
    pub schedule: Schedule,
    version: Version,
}

#[derive(Debug)]
pub enum CreateOutcome {
    Created,
    /// The name is taken, by this schedule.
    Exists(Box<Schedule>),
}

/// A schedule that the due index listed. It may have changed since.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueSchedule(Key);

impl ScheduleRepository {
    pub fn new(store: Arc<dyn KvStore>, retention: Duration) -> Self {
        Self { store, retention }
    }

    /// Stores a new schedule unless its name is taken.
    pub async fn create(
        &self,
        schedule: &Schedule,
        now: Timestamp,
    ) -> Result<CreateOutcome, RepositoryError> {
        let key = schedule_key(&schedule.tenant, &schedule.name);
        let attributes = self.encode(schedule)?;
        match self
            .store
            .put(&key, attributes.clone(), Condition::Absent)
            .await
        {
            Ok(_) => return Ok(CreateOutcome::Created),
            Err(KvError::Conflict) => {}
            Err(error) => return Err(error.into()),
        }

        let Some(item) = self.store.get(&key).await? else {
            // The item was deleted in between. The caller can simply retry.
            return Err(KvError::Unavailable("the name was just released".to_owned()).into());
        };
        if !has_expired(&item, now) {
            return Ok(CreateOutcome::Exists(Box::new(decode(&item)?)));
        }
        // The store deletes expired items in its own time. Replacing one is
        // the same as creating the schedule after the item was deleted.
        self.store
            .put(&key, attributes, Condition::Unchanged(item.version))
            .await?;
        Ok(CreateOutcome::Created)
    }

    pub async fn get(
        &self,
        tenant: &Name,
        name: &Name,
        now: Timestamp,
    ) -> Result<Option<StoredSchedule>, RepositoryError> {
        match self.store.get(&schedule_key(tenant, name)).await? {
            Some(item) if !has_expired(&item, now) => Ok(Some(to_stored(item)?)),
            _ => Ok(None),
        }
    }

    /// Replaces a schedule, provided nobody else has changed it since it was
    /// read. Fails with [`KvError::Conflict`] otherwise.
    pub async fn update(
        &self,
        current: &StoredSchedule,
        next: Schedule,
    ) -> Result<StoredSchedule, RepositoryError> {
        let key = schedule_key(&next.tenant, &next.name);
        let condition = Condition::Unchanged(current.version.clone());
        let version = self.store.put(&key, self.encode(&next)?, condition).await?;
        Ok(StoredSchedule {
            schedule: next,
            version,
        })
    }

    /// Lists schedules in a shard that are probably due, longest due first.
    /// The index can be out of date, so each one has to be loaded and checked.
    pub async fn find_due(
        &self,
        shard: u32,
        now: Timestamp,
        limit: usize,
    ) -> Result<Vec<DueSchedule>, RepositoryError> {
        let keys = self
            .store
            .query_index(&IndexQuery {
                index: DUE_INDEX.to_owned(),
                partition: i64::from(shard).into(),
                up_to: now.as_millis().into(),
                limit,
            })
            .await?;
        Ok(keys.into_iter().map(DueSchedule).collect())
    }

    /// Reads the current state of a schedule that the due index listed.
    pub async fn load_due(
        &self,
        due: &DueSchedule,
        now: Timestamp,
    ) -> Result<Option<StoredSchedule>, RepositoryError> {
        let Some(item) = self.store.get(&due.0).await? else {
            return Ok(None);
        };
        match decode(&item) {
            Ok(schedule) => Ok(Some(StoredSchedule {
                schedule,
                version: item.version,
            })),
            Err(error) => {
                self.move_aside(item, now).await?;
                Err(error)
            }
        }
    }

    /// Makes an unreadable item due later. Left alone, it would stay at the
    /// front of its shard, and enough of them would hide every other schedule
    /// there. Nothing is deleted, so a fixed version can still deliver it.
    async fn move_aside(&self, item: StoredItem, now: Timestamp) -> Result<(), KvError> {
        let mut attributes = item.attributes;
        if attributes.contains_key(attribute::DUE_AT) {
            let later = now.plus(UNREADABLE_DELAY).as_millis();
            attributes.insert(attribute::DUE_AT.to_owned(), later.into());
            self.store
                .put(&item.key, attributes, Condition::Unchanged(item.version))
                .await?;
        }
        Ok(())
    }

    fn encode(&self, schedule: &Schedule) -> Result<Attributes, KvError> {
        let json =
            serde_json::to_string(schedule).map_err(|error| KvError::Invalid(error.to_string()))?;
        let shard = shard_of(&schedule.tenant, &schedule.name);
        let mut attributes = Attributes::from([
            (
                attribute::TENANT.to_owned(),
                schedule.tenant.as_str().into(),
            ),
            (
                attribute::STATE.to_owned(),
                state_name(&schedule.state).into(),
            ),
            (
                attribute::CREATED_AT.to_owned(),
                schedule.created_at.as_millis().into(),
            ),
            (attribute::DUE_SHARD.to_owned(), i64::from(shard).into()),
            (attribute::SCHEDULE.to_owned(), json.into()),
        ]);
        if let Some(due_at) = schedule.due_at() {
            attributes.insert(attribute::DUE_AT.to_owned(), due_at.as_millis().into());
        }
        if let Some(finished_at) = schedule.finished_at() {
            let expires_at = finished_at.plus(self.retention).as_seconds();
            attributes.insert(attribute::EXPIRES_AT.to_owned(), expires_at.into());
        }
        Ok(attributes)
    }
}

fn to_stored(item: StoredItem) -> Result<StoredSchedule, RepositoryError> {
    Ok(StoredSchedule {
        schedule: decode(&item)?,
        version: item.version,
    })
}

fn decode(item: &StoredItem) -> Result<Schedule, RepositoryError> {
    let unreadable = |reason: String| RepositoryError::Unreadable {
        key: item.key.clone(),
        reason,
    };
    let json = item
        .attributes
        .get(attribute::SCHEDULE)
        .and_then(|value| value.as_str())
        .ok_or_else(|| unreadable("it has no content".to_owned()))?;
    serde_json::from_str(json).map_err(|error| unreadable(error.to_string()))
}

fn has_expired(item: &StoredItem, now: Timestamp) -> bool {
    item.attributes
        .get(attribute::EXPIRES_AT)
        .and_then(|value| value.as_integer())
        .is_some_and(|expires_at| expires_at <= now.as_seconds())
}

/// Each schedule has a partition to itself, so writes spread over the store
/// however the schedules are divided between tenants.
fn schedule_key(tenant: &Name, name: &Name) -> Key {
    Key::new(format!("schedule#{tenant}#{name}"), SORT_KEY)
}

/// The FNV-1a hash of the name. The standard library's hasher may change
/// between Rust versions, which would move schedules between shards.
fn shard_of(tenant: &Name, name: &Name) -> u32 {
    let bytes = tenant
        .as_str()
        .bytes()
        .chain(*b"#")
        .chain(name.as_str().bytes());
    let hash = bytes.fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    hash % SHARD_COUNT
}

fn state_name(state: &State) -> &'static str {
    match state {
        State::Scheduled { .. } => "scheduled",
        State::Delivering { .. } => "delivering",
        State::Delivered { .. } => "delivered",
        State::Failed { .. } => "failed",
        State::Cancelled { .. } => "cancelled",
    }
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

    use kv::MemoryStore;

    use super::*;
    use crate::domain::Event;
    use crate::repository::table_schema;
    use crate::test_support::{seconds, test_schedule};

    const RETENTION: Duration = Duration::from_secs(100);

    fn new_repository() -> (Arc<MemoryStore>, ScheduleRepository) {
        // The store never deletes anything, so the repository has to notice
        // expired items itself.
        let store = Arc::new(MemoryStore::new(table_schema("test")).with_clock(|| UNIX_EPOCH));
        (store.clone(), ScheduleRepository::new(store, RETENTION))
    }

    fn key(schedule: &Schedule) -> Key {
        schedule_key(&schedule.tenant, &schedule.name)
    }

    async fn get(repository: &ScheduleRepository, name: &str, now: i64) -> Option<StoredSchedule> {
        let schedule = test_schedule(name);
        repository
            .get(&schedule.tenant, &schedule.name, seconds(now))
            .await
            .unwrap()
    }

    fn cancelled(name: &str, at: i64) -> Schedule {
        test_schedule(name)
            .apply(Event::Cancel, seconds(at))
            .unwrap()
    }

    async fn find_due_anywhere(repository: &ScheduleRepository, now: i64) -> Vec<DueSchedule> {
        let mut found = Vec::new();
        for shard in 0..SHARD_COUNT {
            found.extend(repository.find_due(shard, seconds(now), 10).await.unwrap());
        }
        found
    }

    #[tokio::test]
    async fn reads_back_a_created_schedule() {
        let (_, repository) = new_repository();
        let schedule = test_schedule("a");
        let outcome = repository.create(&schedule, seconds(0)).await.unwrap();
        assert!(matches!(outcome, CreateOutcome::Created));
        assert_eq!(get(&repository, "a", 0).await.unwrap().schedule, schedule);
        assert!(get(&repository, "b", 0).await.is_none());
    }

    #[tokio::test]
    async fn a_taken_name_returns_the_schedule_that_has_it() {
        let (_, repository) = new_repository();
        let first = test_schedule("a");
        let second = Schedule {
            event_id: "other".into(),
            ..first.clone()
        };
        repository.create(&first, seconds(0)).await.unwrap();
        match repository.create(&second, seconds(0)).await.unwrap() {
            CreateOutcome::Exists(existing) => assert_eq!(*existing, first),
            CreateOutcome::Created => panic!("the name was taken"),
        }
    }

    #[tokio::test]
    async fn an_expired_schedule_is_absent_and_its_name_is_free() {
        let (_, repository) = new_repository();
        repository
            .create(&cancelled("a", 10), seconds(10))
            .await
            .unwrap();
        assert!(get(&repository, "a", 109).await.is_some());
        assert!(get(&repository, "a", 110).await.is_none());

        let outcome = repository
            .create(&test_schedule("a"), seconds(110))
            .await
            .unwrap();
        assert!(matches!(outcome, CreateOutcome::Created));
        assert!(get(&repository, "a", 110).await.is_some());
    }

    #[tokio::test]
    async fn an_update_fails_if_the_schedule_has_changed() {
        let (_, repository) = new_repository();
        repository
            .create(&test_schedule("a"), seconds(0))
            .await
            .unwrap();
        let stored = get(&repository, "a", 0).await.unwrap();
        repository.update(&stored, cancelled("a", 1)).await.unwrap();
        let second = repository.update(&stored, cancelled("a", 2)).await;
        assert_eq!(
            second.unwrap_err(),
            RepositoryError::Store(KvError::Conflict)
        );
    }

    #[tokio::test]
    async fn only_due_and_unfinished_schedules_are_found() {
        let (_, repository) = new_repository();
        let schedule = test_schedule("a");
        let due_at = schedule.due_at().unwrap().as_seconds();
        repository.create(&schedule, seconds(0)).await.unwrap();

        assert_eq!(find_due_anywhere(&repository, due_at - 1).await, vec![]);
        let found = find_due_anywhere(&repository, due_at).await;
        assert_eq!(found, vec![DueSchedule(key(&schedule))]);

        let stored = get(&repository, "a", 0).await.unwrap();
        repository.update(&stored, cancelled("a", 1)).await.unwrap();
        assert_eq!(find_due_anywhere(&repository, due_at).await, vec![]);
    }

    #[tokio::test]
    async fn an_unreadable_schedule_is_moved_aside_and_kept() {
        let (store, repository) = new_repository();
        let schedule = test_schedule("a");
        let now = schedule.due_at().unwrap();
        let mut attributes = repository.encode(&schedule).unwrap();
        attributes.insert(attribute::SCHEDULE.to_owned(), "{}".into());
        store
            .put(&key(&schedule), attributes, Condition::Absent)
            .await
            .unwrap();

        let due = DueSchedule(key(&schedule));
        let error = repository.load_due(&due, now).await.unwrap_err();
        assert!(matches!(error, RepositoryError::Unreadable { .. }));

        let now = now.as_seconds();
        assert_eq!(find_due_anywhere(&repository, now).await, vec![]);
        let later = now + UNREADABLE_DELAY.as_secs() as i64;
        assert_eq!(find_due_anywhere(&repository, later).await, vec![due]);
    }

    #[test]
    fn shards_are_stable_and_all_used() {
        let shard = |name: &str| shard_of(&"acme".try_into().unwrap(), &name.try_into().unwrap());
        let used: std::collections::BTreeSet<_> =
            (0..1000).map(|i| shard(&format!("job-{i}"))).collect();
        assert_eq!(used.len(), SHARD_COUNT as usize);
        assert_eq!([shard("a"), shard("b"), shard("invoice-42")], [15, 2, 12]);
    }

    /// Schedules already in a table look like this. If this test fails, a new
    /// release cannot read them: keep reading the old form, and only start to
    /// write a new one once every server can read both.
    #[test]
    fn reads_schedules_written_by_earlier_releases() {
        let json = r#"{
            "tenant": "acme",
            "name": "a",
            "request": {
                "window": { "start": 1000000, "end": 1060000 },
                "target": { "url": "https://example.com/hook", "input": "{}" },
                "retry": { "max_retries": 2, "max_age_seconds": 3600 }
            },
            "client_token": "token",
            "event_id": "event-a",
            "created_at": 0,
            "fire_at": 1000000,
            "attempts": 0,
            "last_error": null,
            "state": { "Scheduled": { "due_at": 1000000 } }
        }"#;
        let schedule: Schedule = serde_json::from_str(json).unwrap();
        assert_eq!(schedule, test_schedule("a"));
    }
}
