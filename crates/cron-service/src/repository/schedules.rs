use std::sync::Arc;
use std::time::Duration;

use kv::{
    Attributes, Condition, IndexEntry, IndexQuery, Key, KvError, KvStore, StoredItem, Version,
};
use thiserror::Error;

use super::{DUE_INDEX, SHARDS_IN_USE, attribute};
use crate::domain::{Name, Schedule, State, Timestamp};

const PARTITION_PREFIX: &str = "schedule#";
const SORT_KEY: &str = "schedule";

/// Inputs longer than this many bytes get an item of their own. Every change
/// of state rewrites the schedule's item, and stores charge for its size.
const LARGE_INPUT: usize = 4 * 1024;

/// How much longer an input is kept than the schedule should need it, in case
/// the service is down for a while and the schedule finishes late.
const INPUT_MARGIN: Duration = Duration::from_secs(30 * 24 * 60 * 60);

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

/// A schedule together with what is needed to replace it.
#[derive(Debug, Clone)]
pub struct StoredSchedule {
    pub schedule: Schedule,
    version: Version,
    placement: Placement,
}

/// What stays the same for as long as the schedule exists.
#[derive(Debug, Clone)]
struct Placement {
    shard: i64,
    /// The sort key of the item that holds the input, if it has one.
    input_key: Option<String>,
}

#[derive(Debug)]
pub enum CreateOutcome {
    Created,
    /// The name is taken, by this schedule.
    Exists(Box<Schedule>),
}

/// A schedule that the due index listed. It may have changed since.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DueSchedule {
    pub key: Key,
    pub tenant: Name,
    pub due_at: Timestamp,
}

/// The schedules in one shard that have been due for longest.
#[derive(Debug)]
pub struct DuePage {
    pub schedules: Vec<DueSchedule>,
    /// The query reached its limit, so more schedules may be due.
    pub is_full: bool,
}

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
        let input = self.store_large_input(schedule).await?;
        let placement = Placement {
            shard: shard_of(&schedule.tenant, &schedule.name).into(),
            input_key: input.as_ref().map(|(key, _)| key.sort.clone()),
        };
        let attributes = self.encode(schedule, &placement)?;
        let outcome = self.create_item(schedule, attributes, now).await;
        // After an unclear answer the input has to stay, since the schedule
        // may exist. If it does not, the input expires.
        if let Ok(CreateOutcome::Exists(_)) = outcome
            && let Some((key, version)) = input
            && let Err(error) = self.store.delete(&key, &version).await
        {
            tracing::debug!(%error, "could not delete an unused input; it will expire");
        }
        outcome
    }

    async fn create_item(
        &self,
        schedule: &Schedule,
        attributes: Attributes,
        now: Timestamp,
    ) -> Result<CreateOutcome, RepositoryError> {
        let key = schedule_key(&schedule.tenant, &schedule.name);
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
            let existing = self.decode(&item).await?;
            return Ok(CreateOutcome::Exists(Box::new(existing.schedule)));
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
            Some(item) if !has_expired(&item, now) => Ok(Some(self.decode(&item).await?)),
            _ => Ok(None),
        }
    }

    /// Replaces a schedule, provided nobody else has changed it since it was
    /// read. Fails with [`KvError::Conflict`] otherwise. The input of a
    /// schedule never changes.
    pub async fn update(
        &self,
        current: &StoredSchedule,
        next: Schedule,
    ) -> Result<StoredSchedule, RepositoryError> {
        let key = schedule_key(&next.tenant, &next.name);
        let condition = Condition::Unchanged(current.version.clone());
        let attributes = self.encode(&next, &current.placement)?;
        let version = self.store.put(&key, attributes, condition).await?;
        Ok(StoredSchedule {
            schedule: next,
            version,
            placement: current.placement.clone(),
        })
    }

    /// Lists schedules in a shard that are probably due, longest due first.
    /// The index can be out of date, so each one has to be loaded and checked.
    pub async fn find_due(
        &self,
        shard: u32,
        now: Timestamp,
        limit: usize,
    ) -> Result<DuePage, RepositoryError> {
        let entries = self
            .store
            .query_index(&IndexQuery {
                index: DUE_INDEX.to_owned(),
                partition: i64::from(shard).into(),
                up_to: now.as_millis().into(),
                limit,
            })
            .await?;
        Ok(DuePage {
            is_full: entries.len() >= limit,
            schedules: entries.into_iter().filter_map(to_due).collect(),
        })
    }

    /// Reads the current state of a schedule that the due index listed.
    pub async fn load_due(
        &self,
        due: &DueSchedule,
        now: Timestamp,
    ) -> Result<Option<StoredSchedule>, RepositoryError> {
        let Some(item) = self.store.get(&due.key).await? else {
            return Ok(None);
        };
        match self.decode(&item).await {
            Ok(stored) => Ok(Some(stored)),
            Err(error @ RepositoryError::Unreadable { .. }) => {
                self.move_aside(item, now).await?;
                Err(error)
            }
            Err(error) => Err(error),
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

    /// Stores the input in an item of its own if it is large. That item is
    /// written first, so a schedule never refers to an input that is missing.
    /// Its key contains the event ID, so another call for the same name cannot
    /// replace it.
    async fn store_large_input(
        &self,
        schedule: &Schedule,
    ) -> Result<Option<(Key, Version)>, KvError> {
        let input = &schedule.request.target.input;
        if input.len() <= LARGE_INPUT {
            return Ok(None);
        }
        let key = Key::new(
            schedule_key(&schedule.tenant, &schedule.name).partition,
            format!("input#{}", schedule.event_id),
        );
        let expires_at = schedule.deadline().plus(self.retention).plus(INPUT_MARGIN);
        let attributes = Attributes::from([
            (attribute::INPUT.to_owned(), input.as_str().into()),
            (
                attribute::EXPIRES_AT.to_owned(),
                expires_at.as_seconds().into(),
            ),
        ]);
        let version = self.store.put(&key, attributes, Condition::Absent).await?;
        Ok(Some((key, version)))
    }

    fn encode(&self, schedule: &Schedule, placement: &Placement) -> Result<Attributes, KvError> {
        let to_json = |schedule: &Schedule| {
            serde_json::to_string(schedule).map_err(|error| KvError::Invalid(error.to_string()))
        };
        let json = if placement.input_key.is_some() {
            let mut without_input = schedule.clone();
            without_input.request.target.input.clear();
            to_json(&without_input)?
        } else {
            to_json(schedule)?
        };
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
            (attribute::DUE_SHARD.to_owned(), placement.shard.into()),
            (attribute::SCHEDULE.to_owned(), json.into()),
        ]);
        if let Some(input_key) = &placement.input_key {
            attributes.insert(attribute::INPUT_KEY.to_owned(), input_key.as_str().into());
        }
        if let Some(due_at) = schedule.due_at() {
            attributes.insert(attribute::DUE_AT.to_owned(), due_at.as_millis().into());
        }
        if let Some(finished_at) = schedule.finished_at() {
            let expires_at = finished_at.plus(self.retention).as_seconds();
            attributes.insert(attribute::EXPIRES_AT.to_owned(), expires_at.into());
        }
        Ok(attributes)
    }

    /// Rebuilds a schedule from its item, and from its input's item if it has
    /// one.
    async fn decode(&self, item: &StoredItem) -> Result<StoredSchedule, RepositoryError> {
        let unreadable = |reason: String| RepositoryError::Unreadable {
            key: item.key.clone(),
            reason,
        };
        let text = |name: &str| item.attributes.get(name).and_then(|value| value.as_str());

        let json =
            text(attribute::SCHEDULE).ok_or_else(|| unreadable("it has no content".to_owned()))?;
        let mut schedule: Schedule =
            serde_json::from_str(json).map_err(|error| unreadable(error.to_string()))?;
        let shard = item
            .attributes
            .get(attribute::DUE_SHARD)
            .and_then(|value| value.as_integer())
            .ok_or_else(|| unreadable("it has no shard".to_owned()))?;

        let input_key = text(attribute::INPUT_KEY).map(str::to_owned);
        if let Some(input_key) = &input_key {
            let key = Key::new(&item.key.partition, input_key);
            let input = self.store.get(&key).await?;
            schedule.request.target.input = input
                .as_ref()
                .and_then(|input| input.attributes.get(attribute::INPUT)?.as_str())
                .ok_or_else(|| unreadable("its input is missing".to_owned()))?
                .to_owned();
        }
        Ok(StoredSchedule {
            schedule,
            version: item.version.clone(),
            placement: Placement { shard, input_key },
        })
    }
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
    Key::new(format!("{PARTITION_PREFIX}{tenant}#{name}"), SORT_KEY)
}

/// The key names the tenant, so a worker can apply the tenant's limit without
/// reading the schedule.
fn to_due(entry: IndexEntry) -> Option<DueSchedule> {
    let tenant = entry
        .key
        .partition
        .strip_prefix(PARTITION_PREFIX)
        .and_then(|rest| rest.split_once('#'))
        .and_then(|(tenant, _)| tenant.try_into().ok());
    let (Some(tenant), Some(due_at)) = (tenant, entry.sort.as_integer()) else {
        tracing::warn!(key = ?entry.key, "the due index lists something that is not a schedule");
        return None;
    };
    Some(DueSchedule {
        key: entry.key,
        tenant,
        due_at: Timestamp::from_millis(due_at),
    })
}

/// The shard for a new schedule: the FNV-1a hash of its tenant and name. It
/// is simple and, unlike the standard library's hasher, never changes.
fn shard_of(tenant: &Name, name: &Name) -> u32 {
    let bytes = tenant
        .as_str()
        .bytes()
        .chain(*b"#")
        .chain(name.as_str().bytes());
    let hash = bytes.fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    hash % SHARDS_IN_USE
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
    use crate::repository::{SHARD_COUNT, table_schema};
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

    fn due(schedule: &Schedule, due_at: i64) -> DueSchedule {
        DueSchedule {
            key: key(schedule),
            tenant: schedule.tenant.clone(),
            due_at: seconds(due_at),
        }
    }

    /// Changes one attribute of a stored schedule behind the repository's back.
    async fn overwrite(store: &MemoryStore, schedule: &Schedule, name: &str, value: kv::Value) {
        let mut item = store.get(&key(schedule)).await.unwrap().unwrap();
        item.attributes.insert(name.to_owned(), value);
        let condition = Condition::Unchanged(item.version);
        store
            .put(&item.key, item.attributes, condition)
            .await
            .unwrap();
    }

    async fn find_due_anywhere(repository: &ScheduleRepository, now: i64) -> Vec<DueSchedule> {
        let mut found = Vec::new();
        for shard in 0..SHARD_COUNT {
            let page = repository.find_due(shard, seconds(now), 10).await.unwrap();
            found.extend(page.schedules);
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
        assert_eq!(found, vec![due(&schedule, due_at)]);

        let stored = get(&repository, "a", 0).await.unwrap();
        repository.update(&stored, cancelled("a", 1)).await.unwrap();
        assert_eq!(find_due_anywhere(&repository, due_at).await, vec![]);
    }

    #[tokio::test]
    async fn an_unreadable_schedule_is_moved_aside_and_kept() {
        let (store, repository) = new_repository();
        let schedule = test_schedule("a");
        let now = schedule.due_at().unwrap();
        repository.create(&schedule, seconds(0)).await.unwrap();
        // A field that a newer release might have added.
        let mut json = serde_json::to_value(&schedule).unwrap();
        json["request"]["target"]["headers"] = "x".into();
        let json = json.to_string();
        overwrite(&store, &schedule, attribute::SCHEDULE, json.as_str().into()).await;

        let found = due(&schedule, now.as_seconds());
        let error = repository.load_due(&found, now).await.unwrap_err();
        assert!(matches!(error, RepositoryError::Unreadable { .. }));

        let now = now.as_seconds();
        assert_eq!(find_due_anywhere(&repository, now).await, vec![]);
        let later = now + UNREADABLE_DELAY.as_secs() as i64;
        let found = find_due_anywhere(&repository, later).await;
        assert_eq!(found, vec![due(&schedule, later)]);
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        assert_eq!(item.attributes[attribute::SCHEDULE], json.as_str().into());
    }

    #[tokio::test]
    async fn a_schedule_stays_in_its_shard() {
        let (store, repository) = new_repository();
        let schedule = test_schedule("a");
        repository.create(&schedule, seconds(0)).await.unwrap();
        // As if it had been created when schedules were spread differently.
        overwrite(&store, &schedule, attribute::DUE_SHARD, 1.into()).await;

        let stored = get(&repository, "a", 0).await.unwrap();
        repository.update(&stored, cancelled("a", 1)).await.unwrap();
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        assert_eq!(item.attributes[attribute::DUE_SHARD], 1.into());
    }

    fn with_large_input(name: &str) -> Schedule {
        let mut schedule = test_schedule(name);
        schedule.request.target.input = "x".repeat(LARGE_INPUT + 1);
        schedule
    }

    #[tokio::test]
    async fn a_large_input_is_written_once() {
        let (store, repository) = new_repository();
        let schedule = with_large_input("a");
        repository.create(&schedule, seconds(0)).await.unwrap();
        let stored = get(&repository, "a", 0).await.unwrap();
        assert_eq!(stored.schedule, schedule);

        let next = schedule.apply(Event::Cancel, seconds(1)).unwrap();
        repository.update(&stored, next.clone()).await.unwrap();
        assert_eq!(get(&repository, "a", 1).await.unwrap().schedule, next);
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        let json = item.attributes[attribute::SCHEDULE].as_str().unwrap();
        assert!(json.len() < 1000, "{json}");
    }

    #[tokio::test]
    async fn a_create_call_for_a_taken_name_leaves_no_input_behind() {
        let (store, repository) = new_repository();
        let first = with_large_input("a");
        repository.create(&first, seconds(0)).await.unwrap();
        let second = Schedule {
            event_id: "other".into(),
            ..first.clone()
        };
        let outcome = repository.create(&second, seconds(0)).await.unwrap();
        assert!(matches!(outcome, CreateOutcome::Exists(existing) if *existing == first));
        let unused = Key::new(key(&first).partition, "input#other");
        assert_eq!(store.get(&unused).await, Ok(None));
    }

    #[test]
    fn shards_are_stable_and_all_used() {
        let shard = |name: &str| shard_of(&"acme".try_into().unwrap(), &name.try_into().unwrap());
        let used: std::collections::BTreeSet<_> =
            (0..1000).map(|i| shard(&format!("job-{i}"))).collect();
        assert_eq!(used.len(), SHARDS_IN_USE as usize);
        assert_eq!([shard("a"), shard("b"), shard("invoice-42")], [15, 2, 12]);
    }

    /// Schedules already in a table look like this. If this test fails, a new
    /// release cannot read them: keep reading the old form, and only start to
    /// write a new one once every server can read both. That includes new
    /// fields, which servers of an earlier release refuse to read.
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
