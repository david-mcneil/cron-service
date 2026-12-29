use std::sync::Arc;
use std::time::Duration;

use kv::{
    Attributes, Changes, Condition, Cursor, IndexEntry, IndexQuery, Key, KvError, KvStore,
    StoredItem, Version,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::{DUE_INDEX, SHARDS_IN_USE, attribute};
use crate::domain::{Name, Progress, Request, Schedule, State, Timestamp};

const PARTITION_PREFIX: &str = "schedule#";
const SORT_KEY: &str = "schedule";

/// Inputs longer than this many bytes get an item of their own. Stores charge
/// for the size of the whole item even if an update changes little of it.
const LARGE_INPUT: usize = 4 * 1024;

/// How much longer an input is kept than the schedule should need it, in case
/// the service is down for a while and the schedule finishes late.
const INPUT_MARGIN: Duration = Duration::from_secs(30 * 24 * 60 * 60);

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RepositoryError {
    #[error(transparent)]
    Store(#[from] KvError),
    /// The stored data is damaged, or was written by a newer release. This
    /// release never writes to such an item.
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

/// A schedule together with what is needed to change it.
#[derive(Debug, Clone)]
pub struct StoredSchedule {
    pub schedule: Schedule,
    version: Version,
}

/// The stored form of everything about a schedule that never changes. The
/// input is empty here if it has an item of its own.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Accepted {
    tenant: Name,
    name: Name,
    request: Request,
    client_token: Option<String>,
    event_id: String,
    created_at: Timestamp,
    fire_at: Timestamp,
}

#[derive(Debug)]
pub enum CreateOutcome {
    Created,
    /// The name is taken, by this schedule.
    Exists(Box<Schedule>),
}

/// A schedule that the due index listed. It may have changed since.
/// These sort like the index does: longest due first.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DueSchedule {
    pub due_at: Timestamp,
    pub key: Key,
    pub tenant: Name,
}

/// Some of the due schedules in one shard, longest due first.
#[derive(Debug)]
pub struct DuePage {
    pub schedules: Vec<DueSchedule>,
    /// Where the next page starts, if more schedules may be due.
    pub next: Option<Cursor>,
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
        let input_key = input.as_ref().map(|(key, _)| key.sort.as_str());
        let attributes = self.encode(schedule, input_key)?;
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

    /// Records how far a delivery has got, provided nobody else has changed the
    /// schedule since it was read. Fails with [`KvError::Conflict`] otherwise.
    pub async fn update(
        &self,
        current: &StoredSchedule,
        progress: Progress,
    ) -> Result<StoredSchedule, RepositoryError> {
        let changes = self.encode_progress(&progress)?;
        self.write(current, progress, changes).await
    }

    /// Like [`Self::update`], and also moves the schedule to another shard. The
    /// index entry moves anyway when the due time changes, so this costs
    /// nothing extra.
    pub async fn update_and_move(
        &self,
        current: &StoredSchedule,
        progress: Progress,
        shard: u32,
    ) -> Result<StoredSchedule, RepositoryError> {
        let mut changes = self.encode_progress(&progress)?;
        changes.insert(
            attribute::DUE_SHARD.to_owned(),
            Some(i64::from(shard).into()),
        );
        self.write(current, progress, changes).await
    }

    async fn write(
        &self,
        current: &StoredSchedule,
        progress: Progress,
        changes: Changes,
    ) -> Result<StoredSchedule, RepositoryError> {
        let key = schedule_key(&current.schedule.tenant, &current.schedule.name);
        let version = self.store.update(&key, changes, &current.version).await?;
        Ok(StoredSchedule {
            schedule: Schedule {
                progress,
                ..current.schedule.clone()
            },
            version,
        })
    }

    /// Lists schedules in a shard that are probably due, longest due first,
    /// starting after the page that `cursor` came from. The index can be out
    /// of date, so each one has to be loaded and checked.
    pub async fn find_due(
        &self,
        shard: u32,
        now: Timestamp,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<DuePage, RepositoryError> {
        let page = self
            .store
            .query_index(&IndexQuery {
                index: DUE_INDEX.to_owned(),
                partition: i64::from(shard).into(),
                up_to: now.as_millis().into(),
                limit,
                cursor,
            })
            .await?;
        Ok(DuePage {
            schedules: page.entries.into_iter().filter_map(to_due).collect(),
            next: page.cursor,
        })
    }

    /// Reads the current state of a schedule that the due index listed.
    pub async fn load_due(
        &self,
        due: &DueSchedule,
    ) -> Result<Option<StoredSchedule>, RepositoryError> {
        match self.store.get(&due.key).await? {
            Some(item) => Ok(Some(self.decode(&item).await?)),
            None => Ok(None),
        }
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

    /// The item of a new schedule.
    fn encode(&self, schedule: &Schedule, input_key: Option<&str>) -> Result<Attributes, KvError> {
        // Names every field, so a new one cannot be forgotten here.
        let Schedule {
            tenant,
            name,
            request,
            client_token,
            event_id,
            created_at,
            fire_at,
            progress,
        } = schedule.clone();
        let mut accepted = Accepted {
            tenant,
            name,
            request,
            client_token,
            event_id,
            created_at,
            fire_at,
        };
        if input_key.is_some() {
            accepted.request.target.input.clear();
        }
        let shard = shard_of(&schedule.tenant, &schedule.name);
        let mut attributes = Attributes::from([
            (
                attribute::TENANT.to_owned(),
                schedule.tenant.as_str().into(),
            ),
            (
                attribute::CREATED_AT.to_owned(),
                created_at.as_millis().into(),
            ),
            (attribute::DUE_SHARD.to_owned(), i64::from(shard).into()),
            (attribute::SCHEDULE.to_owned(), to_json(&accepted)?.into()),
        ]);
        if let Some(input_key) = input_key {
            attributes.insert(attribute::INPUT_KEY.to_owned(), input_key.into());
        }
        let changing = self.encode_progress(&progress)?;
        attributes.extend(
            changing
                .into_iter()
                .filter_map(|(name, value)| Some((name, value?))),
        );
        Ok(attributes)
    }

    /// The attributes that follow from the progress of a schedule. This names
    /// all of them every time, so none keeps a value from an earlier state.
    fn encode_progress(&self, progress: &Progress) -> Result<Changes, KvError> {
        let due_at = progress.due_at().map(|at| at.as_millis().into());
        let expires_at = progress
            .finished_at()
            .map(|at| at.plus(self.retention).as_seconds().into());
        Ok(Changes::from([
            (
                attribute::STATE.to_owned(),
                Some(state_name(&progress.state).into()),
            ),
            (
                attribute::PROGRESS.to_owned(),
                Some(to_json(progress)?.into()),
            ),
            (attribute::DUE_AT.to_owned(), due_at),
            (attribute::EXPIRES_AT.to_owned(), expires_at),
        ]))
    }

    /// Rebuilds a schedule from its item, and from its input's item if it has
    /// one.
    async fn decode(&self, item: &StoredItem) -> Result<StoredSchedule, RepositoryError> {
        let unreadable = |reason: String| RepositoryError::Unreadable {
            key: item.key.clone(),
            reason,
        };
        let text = |name: &str| {
            item.attributes
                .get(name)
                .and_then(|value| value.as_str())
                .ok_or_else(|| unreadable(format!("it has no {name:?}")))
        };
        let Accepted {
            tenant,
            name,
            mut request,
            client_token,
            event_id,
            created_at,
            fire_at,
        } = serde_json::from_str(text(attribute::SCHEDULE)?)
            .map_err(|error| unreadable(error.to_string()))?;
        let progress = serde_json::from_str(text(attribute::PROGRESS)?)
            .map_err(|error| unreadable(error.to_string()))?;

        if item.attributes.contains_key(attribute::INPUT_KEY) {
            let key = Key::new(&item.key.partition, text(attribute::INPUT_KEY)?);
            let input = self.store.get(&key).await?;
            request.target.input = input
                .as_ref()
                .and_then(|input| input.attributes.get(attribute::INPUT)?.as_str())
                .ok_or_else(|| unreadable("its input is missing".to_owned()))?
                .to_owned();
        }
        Ok(StoredSchedule {
            schedule: Schedule {
                tenant,
                name,
                request,
                client_token,
                event_id,
                created_at,
                fire_at,
                progress,
            },
            version: item.version.clone(),
        })
    }
}

fn to_json(value: &impl Serialize) -> Result<String, KvError> {
    serde_json::to_string(value).map_err(|error| KvError::Invalid(error.to_string()))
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

/// One of the shards that schedules are put in, given a `fraction` from 0 up
/// to, but not including, 1.
pub fn pick_shard(fraction: f64) -> u32 {
    ((fraction * f64::from(SHARDS_IN_USE)) as u32).min(SHARDS_IN_USE - 1)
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

    fn cancelled(name: &str, at: i64) -> Progress {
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
            let page = repository.find_due(shard, seconds(now), 10, None).await;
            found.extend(page.unwrap().schedules);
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
        let finished = Schedule {
            progress: cancelled("a", 10),
            ..test_schedule("a")
        };
        repository.create(&finished, seconds(10)).await.unwrap();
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
        let due_at = schedule.progress.due_at().unwrap().as_seconds();
        repository.create(&schedule, seconds(0)).await.unwrap();

        assert_eq!(find_due_anywhere(&repository, due_at - 1).await, vec![]);
        let found = find_due_anywhere(&repository, due_at).await;
        assert_eq!(found, vec![due(&schedule, due_at)]);

        let stored = get(&repository, "a", 0).await.unwrap();
        repository.update(&stored, cancelled("a", 1)).await.unwrap();
        assert_eq!(find_due_anywhere(&repository, due_at).await, vec![]);
    }

    /// Ignoring a new field of the request would deliver something else than
    /// was asked for, and ignoring one of the progress would erase it.
    #[tokio::test]
    async fn a_schedule_with_an_unknown_field_is_refused() {
        let schedule = test_schedule("a");
        for name in [attribute::SCHEDULE, attribute::PROGRESS] {
            let (store, repository) = new_repository();
            repository.create(&schedule, seconds(0)).await.unwrap();
            let item = store.get(&key(&schedule)).await.unwrap().unwrap();
            let json = item.attributes[name].as_str().unwrap();
            let mut json: serde_json::Value = serde_json::from_str(json).unwrap();
            json["added"] = "x".into();
            overwrite(&store, &schedule, name, json.to_string().into()).await;
            let error = repository.load_due(&due(&schedule, 0)).await.unwrap_err();
            assert!(
                matches!(error, RepositoryError::Unreadable { .. }),
                "{error:?}"
            );
        }
    }

    /// An attribute that a newer release added has to survive every change
    /// that this one makes, and so does everything that was accepted.
    #[tokio::test]
    async fn a_change_leaves_the_rest_of_the_item_alone() {
        let (store, repository) = new_repository();
        let schedule = test_schedule("a");
        repository.create(&schedule, seconds(0)).await.unwrap();
        // Declared in the table, and not known for a schedule.
        overwrite(&store, &schedule, attribute::LEASE_OWNER, "x".into()).await;
        let before = store.get(&key(&schedule)).await.unwrap().unwrap();

        let claim = Event::Claim {
            until: seconds(1030),
            claim_id: "c".into(),
        };
        let events = [(claim, 1000), (Event::Accept, 1001)];
        for (event, now) in events {
            let stored = get(&repository, "a", now).await.unwrap();
            let next = stored.schedule.apply(event, seconds(now)).unwrap();
            let updated = repository.update(&stored, next).await.unwrap();
            let read = get(&repository, "a", now).await.unwrap();
            assert_eq!(read.schedule, updated.schedule);

            let after = store.get(&key(&schedule)).await.unwrap().unwrap();
            let changing = [
                attribute::STATE,
                attribute::PROGRESS,
                attribute::DUE_AT,
                attribute::EXPIRES_AT,
            ];
            let rest = |item: &StoredItem| {
                let mut attributes = item.attributes.clone();
                attributes.retain(|name, _| !changing.contains(&name.as_str()));
                attributes
            };
            assert_eq!(rest(&after), rest(&before));
        }
    }

    #[tokio::test]
    async fn an_update_moves_a_schedule_only_when_asked_to() {
        let (store, repository) = new_repository();
        let schedule = test_schedule("a");
        repository.create(&schedule, seconds(0)).await.unwrap();
        // As if it had been created when schedules were spread differently.
        overwrite(&store, &schedule, attribute::DUE_SHARD, 1.into()).await;

        let stored = get(&repository, "a", 0).await.unwrap();
        repository.update(&stored, cancelled("a", 1)).await.unwrap();
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        assert_eq!(item.attributes[attribute::DUE_SHARD], 1.into());

        let schedule = test_schedule("b");
        repository.create(&schedule, seconds(0)).await.unwrap();
        for shard in [3, 4] {
            let stored = get(&repository, "b", 0).await.unwrap();
            let progress = Progress::waiting_until(seconds(5));
            repository
                .update_and_move(&stored, progress, shard)
                .await
                .unwrap();
            let page = repository.find_due(shard, seconds(5), 10, None).await;
            assert_eq!(page.unwrap().schedules, vec![due(&schedule, 5)]);
            assert_eq!(find_due_anywhere(&repository, 5).await.len(), 1);
        }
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

        let updated = repository.update(&stored, cancelled("a", 1)).await.unwrap();
        let read = get(&repository, "a", 1).await.unwrap();
        assert_eq!(read.schedule, updated.schedule);
        assert_eq!(read.schedule.request, schedule.request);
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
    fn every_shard_in_use_can_be_picked() {
        let picked: std::collections::BTreeSet<_> =
            (0..100).map(|i| pick_shard(f64::from(i) / 100.0)).collect();
        assert_eq!(picked, (0..SHARDS_IN_USE).collect());
        assert_eq!(pick_shard(1.0), SHARDS_IN_USE - 1);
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
    #[tokio::test]
    async fn reads_schedules_written_by_earlier_releases() {
        let accepted = r#"{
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
            "fire_at": 1000000
        }"#;
        let progress = r#"{
            "attempts": 0,
            "last_error": null,
            "state": { "Scheduled": { "due_at": 1000000 } }
        }"#;
        let (store, repository) = new_repository();
        let schedule = test_schedule("a");
        let attributes = Attributes::from([
            (attribute::SCHEDULE.to_owned(), accepted.into()),
            (attribute::PROGRESS.to_owned(), progress.into()),
        ]);
        store
            .put(&key(&schedule), attributes, Condition::Absent)
            .await
            .unwrap();
        assert_eq!(get(&repository, "a", 0).await.unwrap().schedule, schedule);

        let states = [
            r#"{"Scheduled":{"due_at":1}}"#,
            r#"{"Delivering":{"claimed_until":1,"claim_id":"c"}}"#,
            r#"{"Delivered":{"at":1}}"#,
            r#"{"Failed":{"at":1}}"#,
            r#"{"Cancelled":{"at":1}}"#,
        ];
        for json in states {
            let state: State = serde_json::from_str(json).unwrap();
            assert_eq!(serde_json::to_string(&state).unwrap(), json);
        }
    }
}
