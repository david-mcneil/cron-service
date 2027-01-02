//! Creates, reads and changes schedules in the table.
//!
//! Several servers and callers can work on the same schedule. A write therefore
//! says which version of the schedule it is based on, and fails if somebody has
//! changed the schedule since. This makes locks unnecessary.

use std::sync::Arc;
use std::time::Duration;

use kv::{
    Attributes, Changes, Condition, Cursor, IndexQuery, Key, KvError, KvStore, StoredItem, Version,
};

use super::due::{DueItem, DuePage};
use super::encoding::{
    decode_item, encode, encode_progress, has_expired, text, to_due, unreadable,
};
use super::guard::GuardedStore;
use super::inputs::{Inputs, StoredInput};
use super::keys::{input_key_of_schedule, schedule_key};
use super::{DUE_INDEX, StorageError, attribute};
use crate::domain::{Name, Progress, Schedule, Timestamp};

pub struct ScheduleStorage {
    pub(super) store: GuardedStore,
    inputs: Inputs,
    /// How long a finished schedule can still be read. Its name stays taken
    /// for as long, so that a late repeat of the create call cannot bring back
    /// a schedule that has been delivered or canceled.
    pub(super) retention: Duration,
}

/// A schedule together with what is needed to change it.
#[derive(Debug, Clone)]
pub struct StoredSchedule {
    pub schedule: Schedule,
    version: Version,
    /// Where the input is, if it has an item of its own.
    input: Option<StoredInput>,
}

#[derive(Debug)]
pub enum CreateOutcome {
    Created,
    /// The name is taken, by this schedule.
    Exists(Box<Schedule>),
}

impl ScheduleStorage {
    pub fn new(store: Arc<dyn KvStore>, retention: Duration) -> Self {
        let store = GuardedStore::new(store);
        Self {
            inputs: Inputs::new(store.clone(), retention),
            store,
            retention,
        }
    }

    /// Stores a new schedule unless its name is taken.
    pub async fn create(
        &self,
        schedule: &Schedule,
        now: Timestamp,
    ) -> Result<CreateOutcome, StorageError> {
        let input = self.inputs.store_if_needed(schedule, None).await?;
        let input_key = input.as_ref().map(|input| input.key.sort.as_str());
        let attributes = encode(schedule, input_key, self.retention)?;
        let outcome = self.create_item(schedule, attributes, now).await;
        // After an unclear answer the input has to stay, since the schedule
        // may exist. If it does not, the input expires.
        if let Ok(CreateOutcome::Exists(_)) = outcome
            && let Some(input) = input
        {
            self.inputs.delete_unused(&input).await;
        }
        outcome
    }

    /// Takes the name for a schedule, or finds out which schedule has it. One
    /// that has expired gives way.
    async fn create_item(
        &self,
        schedule: &Schedule,
        attributes: Attributes,
        now: Timestamp,
    ) -> Result<CreateOutcome, StorageError> {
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
            return Err(StorageError::Unavailable(
                "the name was just released".to_owned(),
            ));
        };
        if !has_expired(&item, now) {
            let existing = self.decode(item).await?;
            return Ok(CreateOutcome::Exists(Box::new(existing.schedule)));
        }
        // The store deletes expired items in its own time. Replacing one is
        // the same as creating the schedule after the item was deleted.
        self.store
            .put(&key, attributes, Condition::Unchanged(item.version))
            .await?;
        Ok(CreateOutcome::Created)
    }

    /// Reads a schedule with its input. One that has expired counts as deleted,
    /// even if the store still has it.
    pub async fn get(
        &self,
        tenant: &Name,
        name: &Name,
        now: Timestamp,
    ) -> Result<Option<StoredSchedule>, StorageError> {
        match self.store.get(&schedule_key(tenant, name)).await? {
            Some(item) if !has_expired(&item, now) => Ok(Some(self.decode(item).await?)),
            _ => Ok(None),
        }
    }

    /// Records how far a delivery has got, provided nobody else has changed the
    /// schedule since it was read. Fails with [`StorageError::Conflict`] otherwise.
    pub async fn update(
        &self,
        current: &StoredSchedule,
        progress: Progress,
    ) -> Result<StoredSchedule, StorageError> {
        let changes = encode_progress(current.schedule.created_at, &progress, self.retention)?;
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
    ) -> Result<StoredSchedule, StorageError> {
        let mut changes = encode_progress(current.schedule.created_at, &progress, self.retention)?;
        changes.insert(
            attribute::DUE_SHARD.to_owned(),
            Some(i64::from(shard).into()),
        );
        self.write(current, progress, changes).await
    }

    /// Stores what an update made of a schedule. Fails like [`Self::update`] if
    /// it has changed since it was read.
    pub async fn replace(
        &self,
        current: &StoredSchedule,
        updated: &Schedule,
        now: Timestamp,
    ) -> Result<(), StorageError> {
        let is_same_input = updated.request.target.input == current.schedule.request.target.input;
        let input = match (&current.input, updated.progress.due_at()) {
            (Some(input), Some(due_at)) if is_same_input => {
                Some(self.inputs.keep(input, due_at).await?)
            }
            _ => self.inputs.store_if_needed(updated, Some(now)).await?,
        };
        let input_key = input.as_ref().map(|input| input.key.sort.as_str());
        let mut changes = encode_progress(updated.created_at, &updated.progress, self.retention)?;
        changes.insert(attribute::INPUT_KEY.to_owned(), None);
        let attributes = encode(updated, input_key, self.retention)?;
        changes.extend(
            attributes
                .into_iter()
                .map(|(name, value)| (name, Some(value))),
        );
        // It stays in its shard.
        changes.remove(attribute::DUE_SHARD);

        let key = schedule_key(&updated.tenant, &updated.name);
        let result = self.store.update(&key, changes, &current.version).await;
        // One of the two inputs is not needed any more, unless they are the
        // same. After an unclear answer both have to stay until they expire.
        let unused = match &result {
            Ok(_) => current.input.as_ref(),
            Err(KvError::Conflict) => input.as_ref(),
            Err(_) => None,
        };
        let old_key = current.input.as_ref().map(|input| &input.key);
        if let Some(unused) = unused
            && old_key != input.as_ref().map(|input| &input.key)
        {
            self.inputs.delete_unused(unused).await;
        }
        result?;
        Ok(())
    }

    /// What the updates of a schedule's progress have in common. The schedule
    /// is only changed if it is still as it was read.
    async fn write(
        &self,
        current: &StoredSchedule,
        progress: Progress,
        changes: Changes,
    ) -> Result<StoredSchedule, StorageError> {
        // Comes first, so that there is no moment at which a schedule has work
        // left and its input may be deleted before that.
        let input = match (&current.input, progress.due_at()) {
            (Some(input), Some(due_at)) => Some(self.inputs.keep(input, due_at).await?),
            (input, _) => input.clone(),
        };
        let key = schedule_key(&current.schedule.tenant, &current.schedule.name);
        let version = self.store.update(&key, changes, &current.version).await?;
        Ok(StoredSchedule {
            schedule: Schedule {
                progress,
                ..current.schedule.clone()
            },
            version,
            input,
        })
    }

    /// Lists schedules in a shard that are probably due at `by`, longest due
    /// first, starting after the page that `cursor` came from. The index can be out
    /// of date, so each one has to be loaded and checked.
    pub async fn find_due(
        &self,
        shard: u32,
        by: Timestamp,
        limit: usize,
        cursor: Option<Cursor>,
    ) -> Result<DuePage, StorageError> {
        let page = self
            .store
            .query_index(&IndexQuery {
                index: DUE_INDEX.to_owned(),
                partition: i64::from(shard).into(),
                up_to: by.as_millis().into(),
                limit,
                cursor,
            })
            .await?;
        Ok(DuePage {
            items: page
                .entries
                .into_iter()
                .filter_map(|entry| to_due(entry, shard))
                .collect(),
            next: page.cursor,
        })
    }

    /// Reads the current state of a schedule that the due index listed.
    pub async fn load_due(&self, due: &DueItem) -> Result<Option<StoredSchedule>, StorageError> {
        match self.store.get(&due.key).await? {
            Some(item) => Ok(Some(self.decode(item).await?)),
            None => Ok(None),
        }
    }

    /// Rebuilds a schedule from its item, and from its input's item if it has
    /// one.
    ///
    /// An update deletes the input that it replaces, and that can happen between
    /// the two reads. The schedule is then read again, and comes back as the
    /// update left it. Every further turn needs another update in between.
    async fn decode(&self, mut item: StoredItem) -> Result<StoredSchedule, StorageError> {
        loop {
            let mut schedule = decode_item(&item)?;
            let mut input = None;
            if let Some(key) = key_of_input(&item)? {
                let Some((text, stored)) = self.inputs.load(&key).await? else {
                    match self.store.get(&item.key).await? {
                        Some(current) if key_of_input(&current)? != Some(key) => item = current,
                        _ => return Err(unreadable(&item, "its input is missing".to_owned())),
                    }
                    continue;
                };
                schedule.request.target.input = text;
                input = Some(stored);
            }
            return Ok(StoredSchedule {
                schedule,
                version: item.version,
                input,
            });
        }
    }
}

/// The key of the item that has the input, if the schedule does not have it
/// itself.
fn key_of_input(item: &StoredItem) -> Result<Option<Key>, StorageError> {
    if !item.attributes.contains_key(attribute::INPUT_KEY) {
        return Ok(None);
    }
    let sort = text(item, attribute::INPUT_KEY)?;
    Ok(Some(input_key_of_schedule(&item.key, sort)))
}

#[cfg(test)]
mod tests {

    use super::super::encoding::{path_hash, shard_of};
    use super::super::keys::input_key;
    use super::super::test_support::*;
    use super::*;
    use crate::domain::{
        Claim, Failure, PastRun, Recurrence, ReplacedRun, Run, State, Timing, Transition,
    };
    use crate::storage::{DueTarget, SHARD_COUNT};
    use crate::test_support::{seconds, test_schedule, zone};

    fn due(schedule: &Schedule, due_at: i64) -> DueItem {
        DueItem {
            key: key(schedule),
            target: DueTarget {
                tenant: schedule.tenant.clone(),
                host: "example.com".to_owned(),
            },
            path_hash: path_hash(&schedule.request.target.url),
            due_at: seconds(due_at),
            shard: shard_of(&schedule.tenant, &schedule.name),
        }
    }

    async fn find_due_anywhere(storage: &ScheduleStorage, now: i64) -> Vec<DueItem> {
        let mut found = Vec::new();
        for shard in 0..SHARD_COUNT {
            let page = storage.find_due(shard, seconds(now), 10, None).await;
            found.extend(page.unwrap().items);
        }
        found
    }

    #[tokio::test]
    async fn reads_back_a_created_schedule() {
        let (_, storage) = new_storage();
        let schedule = test_schedule("a");
        let outcome = storage.create(&schedule, seconds(0)).await.unwrap();
        assert!(matches!(outcome, CreateOutcome::Created));
        assert_eq!(get(&storage, "a", 0).await.unwrap().schedule, schedule);
        assert!(get(&storage, "b", 0).await.is_none());
    }

    #[tokio::test]
    async fn a_taken_name_returns_the_schedule_that_has_it() {
        let (_, storage) = new_storage();
        let first = test_schedule("a");
        let second = Schedule {
            id: "other".to_owned().into(),
            ..first.clone()
        };
        storage.create(&first, seconds(0)).await.unwrap();
        match storage.create(&second, seconds(0)).await.unwrap() {
            CreateOutcome::Exists(existing) => assert_eq!(*existing, first),
            CreateOutcome::Created => panic!("the name was taken"),
        }
    }

    #[tokio::test]
    async fn an_expired_schedule_is_absent_and_its_name_is_free() {
        let (_, storage) = new_storage();
        let finished = Schedule {
            progress: canceled("a", 10),
            ..test_schedule("a")
        };
        storage.create(&finished, seconds(10)).await.unwrap();
        assert!(get(&storage, "a", 109).await.is_some());
        assert!(get(&storage, "a", 110).await.is_none());

        let outcome = storage
            .create(&test_schedule("a"), seconds(110))
            .await
            .unwrap();
        assert!(matches!(outcome, CreateOutcome::Created));
        assert!(get(&storage, "a", 110).await.is_some());
    }

    #[tokio::test]
    async fn an_update_fails_if_the_schedule_has_changed() {
        let (_, storage) = new_storage();
        storage
            .create(&test_schedule("a"), seconds(0))
            .await
            .unwrap();
        let stored = get(&storage, "a", 0).await.unwrap();
        storage.update(&stored, canceled("a", 1)).await.unwrap();
        let second = storage.update(&stored, canceled("a", 2)).await;
        assert_eq!(second.unwrap_err(), StorageError::Conflict);
    }

    #[tokio::test]
    async fn only_due_and_unfinished_schedules_are_found() {
        let (_, storage) = new_storage();
        let schedule = test_schedule("a");
        let due_at = schedule.progress.due_at().unwrap().as_seconds();
        storage.create(&schedule, seconds(0)).await.unwrap();

        assert_eq!(find_due_anywhere(&storage, due_at - 1).await, vec![]);
        let found = find_due_anywhere(&storage, due_at).await;
        assert_eq!(found, vec![due(&schedule, due_at)]);

        let stored = get(&storage, "a", 0).await.unwrap();
        storage.update(&stored, canceled("a", 1)).await.unwrap();
        assert_eq!(find_due_anywhere(&storage, due_at).await, vec![]);
    }

    /// Ignoring a new field of the request would deliver something else than
    /// was asked for, and ignoring one of the progress would erase it.
    #[tokio::test]
    async fn a_schedule_with_an_unknown_field_is_refused() {
        let schedule = test_schedule("a");
        for name in [attribute::SCHEDULE, attribute::PROGRESS] {
            let (store, storage) = new_storage();
            storage.create(&schedule, seconds(0)).await.unwrap();
            let item = store.get(&key(&schedule)).await.unwrap().unwrap();
            let json = item.attributes[name].as_str().unwrap();
            let mut json: serde_json::Value = serde_json::from_str(json).unwrap();
            json["added"] = "x".into();
            overwrite(&store, &schedule, name, json.to_string().into()).await;
            let error = storage.load_due(&due(&schedule, 0)).await.unwrap_err();
            assert!(
                matches!(error, StorageError::Unreadable { .. }),
                "{error:?}"
            );
        }
    }

    /// An attribute that a newer release added has to survive every change
    /// that this one makes, and so does everything that was accepted.
    #[tokio::test]
    async fn a_change_leaves_the_rest_of_the_item_alone() {
        let (store, storage) = new_storage();
        let schedule = test_schedule("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        // Declared in the table, and not known for a schedule.
        overwrite(&store, &schedule, attribute::LEASE_OWNER, "x".into()).await;
        let before = store.get(&key(&schedule)).await.unwrap().unwrap();

        let claim = Transition::Claim(Claim {
            until: seconds(1030),
            claim_id: "c".to_owned().into(),
            was_paused: false,
        });
        let transitions = [(claim, 1000), (Transition::Accept, 1001)];
        for (transition, now) in transitions {
            let stored = get(&storage, "a", now).await.unwrap();
            let next = stored.schedule.apply(transition, seconds(now)).unwrap();
            let updated = storage.update(&stored, next.progress).await.unwrap();
            let read = get(&storage, "a", now).await.unwrap();
            assert_eq!(read.schedule, updated.schedule);

            let after = store.get(&key(&schedule)).await.unwrap().unwrap();
            let changing = [
                attribute::STATE,
                attribute::PROGRESS,
                attribute::DUE_AT,
                attribute::UNFINISHED_SINCE,
                attribute::FAILED_ORDER,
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

    /// Every change of the due time costs two writes to the index.
    #[tokio::test]
    async fn a_claim_leaves_the_due_time_as_it_is() {
        for schedule in [test_schedule("a"), recurring("a")] {
            let (store, storage) = new_storage();
            storage.create(&schedule, seconds(0)).await.unwrap();
            let due_at = async || {
                let item = store.get(&key(&schedule)).await.unwrap().unwrap();
                let due_at = item.attributes.get(attribute::DUE_AT).cloned();
                due_at.and_then(|time| time.as_integer())
            };
            let first = due_at().await.unwrap();
            let apply = async |transition, now| {
                let stored = get(&storage, "a", now).await.unwrap();
                let next = stored.schedule.apply(transition, seconds(now)).unwrap();
                storage.update(&stored, next.progress).await.unwrap();
            };
            // The second one is for when the first has run out.
            for now in [1010, 1040] {
                let claim = Transition::Claim(Claim {
                    until: seconds(now + 30),
                    claim_id: "c".to_owned().into(),
                    was_paused: false,
                });
                apply(claim, now).await;
                assert_eq!(due_at().await, Some(first));
                assert_eq!(find_due_anywhere(&storage, now).await.len(), 1);
            }
            apply(Transition::Accept, 1041).await;
            let next = get(&storage, "a", 1041).await.unwrap().schedule;
            let next = next.progress.due_at().map(|time| time.as_millis());
            assert_eq!(due_at().await, next);
            assert_ne!(next, Some(first));
        }
    }

    #[tokio::test]
    async fn an_update_moves_a_schedule_only_when_asked_to() {
        let (store, storage) = new_storage();
        let schedule = test_schedule("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        // As if it had been created when schedules were spread differently.
        overwrite(&store, &schedule, attribute::DUE_SHARD, 1.into()).await;

        let stored = get(&storage, "a", 0).await.unwrap();
        storage.update(&stored, canceled("a", 1)).await.unwrap();
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        assert_eq!(item.attributes[attribute::DUE_SHARD], 1.into());

        let schedule = test_schedule("b");
        storage.create(&schedule, seconds(0)).await.unwrap();
        for shard in [3, 4] {
            let stored = get(&storage, "b", 0).await.unwrap();
            let progress = Progress::waiting_until(seconds(5));
            storage
                .update_and_move(&stored, progress, shard)
                .await
                .unwrap();
            let page = storage.find_due(shard, seconds(5), 10, None).await;
            let expected = DueItem {
                shard,
                ..due(&schedule, 5)
            };
            assert_eq!(page.unwrap().items, vec![expected]);
            assert_eq!(find_due_anywhere(&storage, 5).await.len(), 1);
        }
    }

    #[tokio::test]
    async fn a_large_input_is_written_once() {
        let (store, storage) = new_storage();
        let schedule = with_large_input("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        let stored = get(&storage, "a", 0).await.unwrap();
        assert_eq!(stored.schedule, schedule);

        let updated = storage.update(&stored, canceled("a", 1)).await.unwrap();
        let read = get(&storage, "a", 1).await.unwrap();
        assert_eq!(read.schedule, updated.schedule);
        assert_eq!(read.schedule.request, schedule.request);
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        let json = item.attributes[attribute::SCHEDULE].as_str().unwrap();
        assert!(json.len() < 1000, "{json}");
    }

    /// Earlier releases did so with up to 4 KB.
    #[tokio::test]
    async fn an_input_that_is_in_the_item_of_its_schedule_stays_there() {
        let (store, storage) = new_storage();
        let schedule = with_large_input("a");
        let attributes = encode(&schedule, None, RETENTION).unwrap();
        store
            .put(&key(&schedule), attributes, Condition::Absent)
            .await
            .unwrap();
        let stored = get(&storage, "a", 0).await.unwrap();
        assert_eq!(stored.schedule, schedule);

        storage.update(&stored, canceled("a", 1)).await.unwrap();
        let read = get(&storage, "a", 1).await.unwrap();
        assert_eq!(read.schedule.request, schedule.request);
        assert!(read.input.is_none());
    }

    #[tokio::test]
    async fn a_create_call_for_a_taken_name_leaves_no_input_behind() {
        let (store, storage) = new_storage();
        let first = with_large_input("a");
        storage.create(&first, seconds(0)).await.unwrap();
        let second = Schedule {
            id: "other".to_owned().into(),
            ..first.clone()
        };
        let outcome = storage.create(&second, seconds(0)).await.unwrap();
        assert!(matches!(outcome, CreateOutcome::Exists(existing) if *existing == first));
        let unused = Key::new(key(&first).partition, "inputother");
        assert_eq!(store.get(&unused).await, Ok(None));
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
            "id": "ida",
            "created_at": 0,
            "fire_at": 1000000
        }"#;
        let progress = r#"{
            "attempts": 0,
            "last_error": null,
            "state": { "Scheduled": { "due_at": 1000000 } }
        }"#;
        let (store, storage) = new_storage();
        let schedule = test_schedule("a");
        let attributes = Attributes::from([
            (attribute::SCHEDULE.to_owned(), accepted.into()),
            (attribute::PROGRESS.to_owned(), progress.into()),
        ]);
        store
            .put(&key(&schedule), attributes, Condition::Absent)
            .await
            .unwrap();
        assert_eq!(get(&storage, "a", 0).await.unwrap().schedule, schedule);

        let states = [
            r#"{"Scheduled":{"due_at":1}}"#,
            r#"{"Delivering":{"claimed_until":1,"claim_id":"c"}}"#,
            r#"{"Delivered":{"at":1}}"#,
            r#"{"Failed":{"at":1}}"#,
            r#"{"Canceled":{"at":1}}"#,
        ];
        for json in states {
            let state: State = serde_json::from_str(json).unwrap();
            assert_eq!(serde_json::to_string(&state).unwrap(), json);
        }
    }

    fn recurring(name: &str) -> Schedule {
        let mut schedule = test_schedule(name);
        schedule.request.timing = Timing::Recurring(Recurrence {
            rule: "rate(5 minutes)".to_owned().try_into().unwrap(),
            start: Some(seconds(1000)),
            end: None,
            window_minutes: 1,
        });
        schedule.request.zone = zone("Europe/Berlin");
        schedule.run_delay = Duration::from_secs(7);
        schedule.first_fire_at = seconds(1007);
        schedule.progress = Progress {
            run: Some(Run {
                time: seconds(1000),
                last: None,
            }),
            ..Progress::waiting_until(seconds(1007))
        };
        schedule
    }

    /// See the test above for what to do if this fails.
    #[tokio::test]
    async fn the_stored_form_of_a_recurring_schedule_stays_the_same() {
        let (store, storage) = new_storage();
        let mut schedule = recurring("a");
        schedule.progress.run.as_mut().unwrap().last = Some(PastRun {
            time: seconds(700),
            attempts: 1,
            finished_at: seconds(701),
            error: None,
        });
        schedule.progress.replaced = Some(ReplacedRun {
            time: seconds(900),
            attempts: 2,
            claimed_until: seconds(930),
            claim_id: "c".to_owned().into(),
        });
        schedule.progress.failure = Some(Failure {
            time: seconds(400),
            attempts: 2,
            error: Some("status 503".to_owned()),
            missed_runs: 3,
            listed_at: seconds(701),
            is_over: true,
        });
        storage.create(&schedule, seconds(0)).await.unwrap();
        assert_eq!(get(&storage, "a", 0).await.unwrap().schedule, schedule);
        let item = store.get(&key(&schedule)).await.unwrap().unwrap();
        let json = |name| -> serde_json::Value {
            serde_json::from_str(item.attributes[name].as_str().unwrap()).unwrap()
        };
        let accepted = json(attribute::SCHEDULE);
        assert_eq!(
            accepted["request"]["recurrence"],
            serde_json::json!({
                "rule": "rate(5 minutes)",
                "start": 1_000_000,
                "window_minutes": 1
            })
        );
        assert_eq!(accepted["request"]["zone"], "Europe/Berlin");
        assert_eq!(accepted["run_delay_ms"], 7000);
        assert_eq!(
            json(attribute::PROGRESS)["run"],
            serde_json::json!({
                "time": 1_000_000,
                "last": {
                    "time": 700_000,
                    "attempts": 1,
                    "finished_at": 701_000,
                    "error": null
                }
            })
        );
        assert_eq!(
            json(attribute::PROGRESS)["replaced"],
            serde_json::json!({
                "time": 900_000,
                "attempts": 2,
                "claimed_until": 930_000,
                "claim_id": "c"
            })
        );
        assert_eq!(
            json(attribute::PROGRESS)["failure"],
            serde_json::json!({
                "time": 400_000,
                "attempts": 2,
                "error": "status 503",
                "missed_runs": 3,
                "listed_at": 701_000,
                "is_over": true
            })
        );
        assert_eq!(
            item.attributes[attribute::FAILED_ORDER].as_integer(),
            Some(-701_000)
        );
    }

    /// A recurring schedule can go on for years, and its input must not expire
    /// before it.
    #[tokio::test]
    async fn an_input_is_kept_for_as_long_as_its_schedule_goes_on() {
        let (store, storage) = new_storage();
        let mut schedule = recurring("a");
        schedule.request.target.input = "x".repeat(LONG);
        storage.create(&schedule, seconds(0)).await.unwrap();
        let input_key = input_key(&schedule.tenant, &schedule.name, &schedule.id, None);
        let expiry = async || {
            let input = store.get(&input_key).await.unwrap().unwrap();
            input.attributes[attribute::EXPIRES_AT].as_integer()
        };
        let first_expiry = expiry().await.unwrap();

        let mut stored = get(&storage, "a", 0).await.unwrap();
        let day = 24 * 60 * 60;
        let mut writes = 0;
        for time in (0..100).map(|index| 1000 + index * day) {
            let before = expiry().await.unwrap();
            let progress = Progress::waiting_until(seconds(time));
            stored = storage.update(&stored, progress).await.unwrap();
            let after = expiry().await.unwrap();
            writes += u32::from(before != after);
            assert!(after >= time + 15 * day, "{time}");
        }
        assert!(expiry().await.unwrap() > first_expiry);
        // Writing it for every run would cost as much as the runs themselves.
        assert!((4..=7).contains(&writes), "{writes}");

        let ended = stored
            .schedule
            .apply(Transition::Cancel, seconds(0))
            .unwrap();
        storage.update(&stored, ended.progress).await.unwrap();
        let schedule = get(&storage, "a", 0).await.unwrap().schedule;
        assert_eq!(schedule.request.target.input.len(), LONG);
    }

    /// Two writes are needed then, and the second one can fail. Whoever tries
    /// again has to get past the first.
    #[tokio::test]
    async fn an_update_can_be_repeated_after_the_input_was_given_more_time() {
        let (store, storage) = new_storage();
        let mut schedule = recurring("a");
        schedule.request.target.input = "x".repeat(LONG);
        storage.create(&schedule, seconds(0)).await.unwrap();
        let current = get(&storage, "a", 0).await.unwrap();
        let due_at = seconds(100 * 24 * 60 * 60);
        let input = current.input.as_ref().unwrap();
        storage.inputs.keep(input, due_at).await.unwrap();

        let progress = Progress::waiting_until(due_at);
        let updated = storage.update(&current, progress.clone()).await;
        assert_eq!(updated.unwrap().schedule.progress, progress);

        // Somebody who still has the old version of the schedule is told so.
        let late = storage.update(&current, progress.clone()).await;
        assert_eq!(late.unwrap_err(), StorageError::Conflict);

        let current = get(&storage, "a", 0).await.unwrap();
        let input = current.input.as_ref().unwrap();
        store.delete(&input.key, &input.version).await.unwrap();
        let later = Progress::waiting_until(seconds(200 * 24 * 60 * 60));
        let result = storage.update(&current, later).await;
        assert_eq!(result.unwrap_err(), StorageError::Conflict);
        // Reading it again, as after any conflict, shows what is wrong.
        let result = storage.get(&schedule.tenant, &schedule.name, seconds(0));
        assert!(matches!(result.await, Err(StorageError::Unreadable { .. })));
    }

    #[tokio::test]
    async fn an_update_deletes_the_input_that_it_replaces() {
        let (store, storage) = new_storage();
        let first = with_large_input("a");
        storage.create(&first, seconds(0)).await.unwrap();
        let old = get(&storage, "a", 0).await.unwrap();
        let mut second = first.clone();
        second.request.target.input = "y".repeat(LONG);
        storage.replace(&old, &second, seconds(1)).await.unwrap();
        let new = get(&storage, "a", 0).await.unwrap();
        assert_eq!(new.schedule, second);
        let key_of = |stored: &StoredSchedule| stored.input.as_ref().unwrap().key.clone();
        assert_ne!(key_of(&old), key_of(&new));
        assert_eq!(store.get(&key_of(&old)).await, Ok(None));

        // Too late, so nothing changes and no input is left behind.
        let mut third = first.clone();
        third.request.target.input = "z".repeat(LONG);
        let late = storage.replace(&old, &third, seconds(2)).await;
        assert_eq!(late, Err(StorageError::Conflict));
        assert_eq!(get(&storage, "a", 0).await.unwrap().schedule, second);
        let unused = Key::new(key(&first).partition, "inputidat2000");
        assert_eq!(store.get(&unused).await, Ok(None));

        // An update that keeps the input does not write it again.
        let mut fourth = second.clone();
        fourth.request.retry.max_retries = 1;
        storage.replace(&new, &fourth, seconds(3)).await.unwrap();
        let newest = get(&storage, "a", 0).await.unwrap();
        assert_eq!(newest.schedule, fourth);
        assert_eq!(key_of(&newest), key_of(&new));

        // A small one needs no item.
        let small = test_schedule("a");
        storage.replace(&newest, &small, seconds(4)).await.unwrap();
        let stored = get(&storage, "a", 0).await.unwrap();
        assert_eq!(stored.schedule, small);
        assert!(stored.input.is_none());
        assert_eq!(store.get(&key_of(&newest)).await, Ok(None));
    }

    /// Another server may have read the schedule and not yet its input.
    #[tokio::test]
    async fn a_schedule_is_read_again_if_its_input_was_replaced_meanwhile() {
        let (store, storage) = new_storage();
        let first = with_large_input("a");
        storage.create(&first, seconds(0)).await.unwrap();
        let mut large = first.clone();
        large.request.target.input = "y".repeat(LONG);
        for (time, updated) in [(1, large), (2, test_schedule("a"))] {
            let read_before = store.get(&key(&first)).await.unwrap().unwrap();
            let old = get(&storage, "a", 0).await.unwrap();
            storage
                .replace(&old, &updated, seconds(time))
                .await
                .unwrap();
            let read = storage.decode(read_before).await.unwrap();
            assert_eq!(read.schedule, updated);
            // A server that got further with the old one learns the same.
            let later = Progress::waiting_until(seconds(200 * 24 * 60 * 60));
            let late = storage.update(&old, later).await;
            assert_eq!(late.unwrap_err(), StorageError::Conflict);
        }
    }

    #[tokio::test]
    async fn an_update_moves_the_due_time_and_the_host() {
        let (_, storage) = new_storage();
        let first = test_schedule("a");
        storage.create(&first, seconds(0)).await.unwrap();
        let old = get(&storage, "a", 0).await.unwrap();
        let mut second = first.clone();
        second.request.target.url = "https://other.example/".parse().unwrap();
        second.timing_since = seconds(5);
        second.progress = Progress::waiting_until(seconds(77));
        storage.replace(&old, &second, seconds(5)).await.unwrap();
        let found = find_due_anywhere(&storage, 1_000_000).await;
        let mut expected = due(&second, 77);
        expected.target.host = "other.example".to_owned();
        assert_eq!(found, [expected]);
        assert_eq!(get(&storage, "a", 0).await.unwrap().schedule, second);
    }
}
