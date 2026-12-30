use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use kv::{
    Attributes, Changes, Condition, Cursor, IndexEntry, IndexQuery, Key, KvError, KvStore,
    MAX_INTEGER, StoredItem, Version,
};
use thiserror::Error;

use super::encoding::{
    decode_item, encode, encode_progress, failed_order, has_expired, schedule_key, text, to_due,
    to_list_position,
};
use super::{CREATED_INDEX, DUE_INDEX, FAILED_INDEX, attribute, to_attributes};
use crate::domain::{
    ListPosition, Listed, Name, Progress, Schedule, SchedulePage, State, Timestamp,
};

/// Inputs longer than this many bytes get an item of their own. Stores charge
/// for the size of the whole item even if an update changes little of it.
const LARGE_INPUT: usize = 4 * 1024;

/// How much longer an input is kept than the schedule should need it. Half of
/// this is for the case that the service is down for a while and the schedule
/// finishes late. While a schedule goes on, its input is given more time
/// whenever less than that half is left, so about every 15 days.
const INPUT_MARGIN: Duration = Duration::from_secs(30 * 24 * 60 * 60);

/// How many schedules a list call reads at the same time.
const READS_AT_ONCE: usize = 10;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RepositoryError {
    #[error(transparent)]
    Store(#[from] KvError),
    /// The stored data is damaged, or was written by a newer release. This
    /// release never writes to such an item.
    #[error("the stored item {key:?} cannot be read: {reason}")]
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
    /// Where the input is, if it has an item of its own.
    input: Option<StoredInput>,
}

#[derive(Debug, Clone)]
struct StoredInput {
    key: Key,
    version: Version,
    expires_at: i64,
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
    pub target: DueTarget,
    /// The shard of the due index that lists it.
    pub shard: u32,
}

/// Where the event of a schedule goes. The same host is another target for
/// another tenant, so that tenants cannot affect each other through it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DueTarget {
    pub tenant: Name,
    /// Empty if the index does not say, as for a schedule that a release from
    /// before this attribute has stored. Those of one tenant count as having
    /// the same target.
    pub host: String,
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
        let input_key = format!("input#{}", schedule.event_id);
        let input = self.store_large_input(schedule, input_key).await?;
        let input_key = input.as_ref().map(|input| input.key.sort.as_str());
        let attributes = encode(schedule, input_key, self.retention)?;
        let outcome = self.create_item(schedule, attributes, now).await;
        // After an unclear answer the input has to stay, since the schedule
        // may exist. If it does not, the input expires.
        if let Ok(CreateOutcome::Exists(_)) = outcome
            && let Some(input) = input
        {
            self.delete_unused(&input).await;
        }
        outcome
    }

    async fn delete_unused(&self, input: &StoredInput) {
        if let Err(error) = self.store.delete(&input.key, &input.version).await {
            tracing::debug!(%error, "could not delete an unused input; it will expire");
        }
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
        let changes = encode_progress(&progress, self.retention)?;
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
        let mut changes = encode_progress(&progress, self.retention)?;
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
    ) -> Result<(), RepositoryError> {
        let is_same_input = updated.request.target.input == current.schedule.request.target.input;
        let input = match (&current.input, updated.progress.due_at()) {
            (Some(input), Some(due_at)) if is_same_input => {
                Some(self.keep_input(input, due_at).await?)
            }
            // The old input stays until it expires, because a server may have
            // read the old schedule and be about to read its input.
            _ => {
                let input_key = format!("input#{}#{}", updated.event_id, now.as_millis());
                self.store_large_input(updated, input_key).await?
            }
        };
        let input_key = input.as_ref().map(|input| input.key.sort.as_str());
        let mut changes = encode_progress(&updated.progress, self.retention)?;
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
        if result == Err(KvError::Conflict)
            && !is_same_input
            && let Some(input) = input
        {
            self.delete_unused(&input).await;
        }
        result?;
        Ok(())
    }

    async fn write(
        &self,
        current: &StoredSchedule,
        progress: Progress,
        changes: Changes,
    ) -> Result<StoredSchedule, RepositoryError> {
        // Comes first, so that there is no moment at which a schedule has work
        // left and its input may be deleted before that.
        let input = match (&current.input, progress.due_at()) {
            (Some(input), Some(due_at)) => Some(self.keep_input(input, due_at).await?),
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

    /// Makes sure that an input outlasts a schedule that is due at `due_at`.
    ///
    /// Never fails with [`KvError::Conflict`], which would tell the caller that
    /// the schedule has changed. If the input has, it was given more time: by an
    /// earlier try of the same change, or by another server. Whether the
    /// schedule has changed is found out when it is written.
    async fn keep_input(
        &self,
        input: &StoredInput,
        due_at: Timestamp,
    ) -> Result<StoredInput, RepositoryError> {
        let needed_until = due_at.plus(self.retention);
        let is_enough = |input: &StoredInput| {
            input.expires_at >= needed_until.plus(INPUT_MARGIN / 2).as_seconds()
        };
        if is_enough(input) {
            return Ok(input.clone());
        }
        let expires_at = needed_until.plus(INPUT_MARGIN).as_seconds();
        let changes = Changes::from([(attribute::EXPIRES_AT.to_owned(), Some(expires_at.into()))]);
        match self.store.update(&input.key, changes, &input.version).await {
            Ok(version) => Ok(StoredInput {
                key: input.key.clone(),
                version,
                expires_at,
            }),
            Err(KvError::Conflict) => {
                let (_, current) = self.load_input(input.key.clone()).await?;
                if is_enough(&current) {
                    Ok(current)
                } else {
                    let reason = "its input was changed at the same time".to_owned();
                    Err(KvError::Unavailable(reason).into())
                }
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn load_input(&self, key: Key) -> Result<(String, StoredInput), RepositoryError> {
        let missing = || RepositoryError::Unreadable {
            key: key.clone(),
            reason: "the input is missing".to_owned(),
        };
        let stored = self.store.get(&key).await?.ok_or_else(missing)?;
        let attribute = |name| stored.attributes.get(name);
        let text = attribute(attribute::INPUT).and_then(|text| text.as_str());
        let expires_at = attribute(attribute::EXPIRES_AT).and_then(|time| time.as_integer());
        let (Some(text), Some(expires_at)) = (text, expires_at) else {
            return Err(missing());
        };
        let input = StoredInput {
            key: key.clone(),
            expires_at,
            version: stored.version.clone(),
        };
        Ok((text.to_owned(), input))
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
    ) -> Result<DuePage, RepositoryError> {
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
            schedules: page
                .entries
                .into_iter()
                .filter_map(|entry| to_due(entry, shard))
                .collect(),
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

    /// Lists the schedules of a tenant that have not expired, starting after the
    /// position `after`. The indexes can be out of date, so each schedule is read
    /// and checked.
    pub async fn list(
        &self,
        tenant: &Name,
        now: Timestamp,
        listed: &Listed,
        limit: usize,
        after: Option<&ListPosition>,
    ) -> Result<SchedulePage, RepositoryError> {
        let (index, up_to) = match listed {
            Listed::All => (CREATED_INDEX, MAX_INTEGER),
            Listed::Failed { since } => {
                let oldest_kept = now.minus(self.retention);
                let since = since.map_or(oldest_kept, |since| since.max(oldest_kept));
                (FAILED_INDEX, failed_order(since))
            }
        };
        let after = after.map(|after| (&after.name, order_of(listed, after.time)));
        // Stores refuse a position beyond the end of the query. A caller can
        // get there by waiting, as the oldest failures expire.
        if after.is_some_and(|(_, order)| order > up_to) {
            return Ok(SchedulePage {
                schedules: Vec::new(),
                next: None,
            });
        }
        let page = self
            .store
            .query_index(&IndexQuery {
                index: index.to_owned(),
                partition: tenant.as_str().into(),
                up_to: up_to.into(),
                limit,
                cursor: after.map(|(name, order)| {
                    Cursor::in_index(&order.to_string(), &schedule_key(tenant, name))
                }),
            })
            .await?;

        let mut schedules = Vec::new();
        for entries in page.entries.chunks(READS_AT_ONCE) {
            let reads = entries
                .iter()
                .map(|entry| self.load_listed(entry, listed, now));
            for schedule in join_all(reads).await {
                match schedule {
                    Ok(schedule) => schedules.extend(schedule),
                    // It would otherwise block the list for good.
                    Err(error @ RepositoryError::Unreadable { .. }) => {
                        tracing::error!(%error, "left a schedule out of a list");
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        let to_position = |cursor| -> Result<ListPosition, KvError> {
            let (name, order) = to_list_position(tenant, &cursor)?;
            let time = match listed {
                Listed::All => Timestamp::from_millis(order),
                Listed::Failed { .. } => Timestamp::from_millis(order.saturating_neg()),
            };
            Ok(ListPosition { time, name })
        };
        Ok(SchedulePage {
            schedules,
            next: page.cursor.map(to_position).transpose()?,
        })
    }

    /// Reads a schedule that an index listed, without its input. Returns `None`
    /// if the entry is out of date.
    async fn load_listed(
        &self,
        entry: &IndexEntry,
        listed: &Listed,
        now: Timestamp,
    ) -> Result<Option<Schedule>, RepositoryError> {
        let Some(item) = self.store.get(&entry.key).await? else {
            return Ok(None);
        };
        if has_expired(&item, now) {
            return Ok(None);
        }
        let mut schedule = decode_item(&item)?;
        schedule.request.target.input.clear();
        // The name may have been used again since. That schedule has an entry of
        // its own if it belongs in the list.
        let time = match (listed, &schedule.progress.state) {
            (Listed::All, _) => Some(schedule.created_at),
            (Listed::Failed { .. }, State::Failed { at }) => Some(*at),
            (Listed::Failed { .. }, _) => None,
        };
        let is_current = time.is_some_and(|time| entry.sort == order_of(listed, time).into());
        Ok(is_current.then_some(schedule))
    }

    /// Stores the input in an item of its own if it is large. That item is
    /// written first, so a schedule never refers to an input that is missing.
    /// Its `sort_key` contains the event ID, so another call for the same name
    /// cannot replace it.
    async fn store_large_input(
        &self,
        schedule: &Schedule,
        sort_key: String,
    ) -> Result<Option<StoredInput>, KvError> {
        let input = &schedule.request.target.input;
        if input.len() <= LARGE_INPUT {
            return Ok(None);
        }
        let key = Key::new(
            schedule_key(&schedule.tenant, &schedule.name).partition,
            sort_key,
        );
        let expires_at = schedule.deadline().plus(self.retention).plus(INPUT_MARGIN);
        let expires_at = expires_at.as_seconds();
        let attributes = to_attributes([
            (attribute::INPUT, input.as_str().into()),
            (attribute::EXPIRES_AT, expires_at.into()),
        ]);
        let version = self.store.put(&key, attributes, Condition::Absent).await?;
        Ok(Some(StoredInput {
            key,
            version,
            expires_at,
        }))
    }

    /// Rebuilds a schedule from its item, and from its input's item if it has
    /// one.
    async fn decode(&self, item: &StoredItem) -> Result<StoredSchedule, RepositoryError> {
        let mut schedule = decode_item(item)?;
        let mut input = None;
        if item.attributes.contains_key(attribute::INPUT_KEY) {
            let key = Key::new(&item.key.partition, text(item, attribute::INPUT_KEY)?);
            let (text, stored) = self.load_input(key).await?;
            schedule.request.target.input = text;
            input = Some(stored);
        }
        Ok(StoredSchedule {
            schedule,
            version: item.version.clone(),
            input,
        })
    }
}

/// What the index of a list sorts a schedule by that was created, or failed, at
/// `time`.
fn order_of(listed: &Listed, time: Timestamp) -> i64 {
    match listed {
        Listed::All => time.as_millis(),
        Listed::Failed { .. } => failed_order(time),
    }
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

    use kv::MemoryStore;

    use super::super::encoding::shard_of;
    use super::*;
    use crate::domain::{Event, PastRun, Recurrence, Run, Timing};
    use crate::repository::{SHARD_COUNT, table_schema};
    use crate::test_support::{seconds, test_schedule, zone};

    const FAILED: Listed = Listed::Failed { since: None };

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
            target: DueTarget {
                tenant: schedule.tenant.clone(),
                host: "example.com".to_owned(),
            },
            due_at: seconds(due_at),
            shard: shard_of(&schedule.tenant, &schedule.name),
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
            event_id: "other".to_owned().into(),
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
            claim_id: "c".to_owned().into(),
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
            let expected = DueSchedule {
                shard,
                ..due(&schedule, 5)
            };
            assert_eq!(page.unwrap().schedules, vec![expected]);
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
            event_id: "other".to_owned().into(),
            ..first.clone()
        };
        let outcome = repository.create(&second, seconds(0)).await.unwrap();
        assert!(matches!(outcome, CreateOutcome::Exists(existing) if *existing == first));
        let unused = Key::new(key(&first).partition, "input#other");
        assert_eq!(store.get(&unused).await, Ok(None));
    }

    fn failed(schedule: Schedule, at: i64) -> Schedule {
        let state = State::Failed { at: seconds(at) };
        Schedule {
            progress: Progress {
                attempts: 1,
                last_error: Some("no".to_owned()),
                state,
                run: None,
            },
            ..schedule
        }
    }

    /// The names on each page.
    async fn list_failed(
        repository: &ScheduleRepository,
        tenant: &str,
        now: i64,
        since: Option<i64>,
        limit: usize,
    ) -> Vec<Vec<String>> {
        let tenant = tenant.try_into().unwrap();
        let (mut pages, mut after) = (Vec::new(), None);
        loop {
            let since = since.map(seconds);
            let page = repository
                .list(
                    &tenant,
                    seconds(now),
                    &Listed::Failed { since },
                    limit,
                    after.as_ref(),
                )
                .await
                .unwrap();
            let names = page.schedules.iter().map(|s| s.name.to_string());
            pages.push(names.collect());
            after = page.next;
            if after.is_none() {
                return pages;
            }
        }
    }

    #[tokio::test]
    async fn failed_schedules_are_listed_latest_first() {
        let (_, repository) = new_repository();
        for (name, at) in [("a", 10), ("b", 30), ("c", 20), ("d", 20), ("e", 20)] {
            let schedule = failed(test_schedule(name), at);
            repository.create(&schedule, seconds(0)).await.unwrap();
        }
        let mut other = failed(test_schedule("x"), 25);
        other.tenant = "globex".try_into().unwrap();
        repository.create(&other, seconds(0)).await.unwrap();
        for name in ["waiting", "cancelled"] {
            repository
                .create(&test_schedule(name), seconds(0))
                .await
                .unwrap();
        }
        let stored = get(&repository, "cancelled", 0).await.unwrap();
        let progress = cancelled("cancelled", 1);
        repository.update(&stored, progress).await.unwrap();

        let list = async |tenant, now, since, limit| {
            list_failed(&repository, tenant, now, since, limit).await
        };
        assert_eq!(
            list("acme", 40, None, 10).await,
            [["b", "c", "d", "e", "a"]]
        );
        let pages = list("acme", 40, None, 2).await;
        assert_eq!(pages, [vec!["b", "c"], vec!["d", "e"], vec!["a"]]);
        assert_eq!(list("globex", 40, None, 10).await, [["x"]]);
        assert_eq!(list("nobody", 40, None, 10).await, [[""; 0]]);
        let since = list("acme", 40, Some(20), 10).await;
        assert_eq!(since, [["b", "c", "d", "e"]]);
        assert_eq!(list("acme", 119, None, 10).await, since);
        assert_eq!(list("acme", 120, None, 10).await, [["b"]]);
    }

    #[tokio::test]
    async fn a_schedule_is_listed_once_it_has_failed() {
        let (_, repository) = new_repository();
        let schedule = test_schedule("a");
        repository.create(&schedule, seconds(0)).await.unwrap();
        let steps = [
            (
                Event::Claim {
                    until: seconds(1030),
                    claim_id: "c".to_owned().into(),
                },
                0,
            ),
            (Event::Reject { error: "no".into() }, 1),
        ];
        for (event, listed) in steps {
            let stored = get(&repository, "a", 1000).await.unwrap();
            let next = stored.schedule.apply(event, seconds(1000)).unwrap();
            repository.update(&stored, next).await.unwrap();
            let page = repository
                .list(&schedule.tenant, seconds(1000), &FAILED, 10, None)
                .await
                .unwrap();
            assert_eq!(page.schedules.len(), listed);
            for found in page.schedules {
                assert_eq!(found.progress.last_error.as_deref(), Some("no"));
            }
        }
        // Its name is free again after a while, and the next one has not failed.
        repository
            .create(&test_schedule("a"), seconds(1100))
            .await
            .unwrap();
        let empty = [[""; 0]];
        let list = list_failed(&repository, "acme", 1100, Some(0), 10).await;
        assert_eq!(list, empty);
    }

    #[tokio::test]
    async fn no_input_is_listed_whatever_its_size() {
        let (_, repository) = new_repository();
        for schedule in [test_schedule("small"), with_large_input("large")] {
            let schedule = failed(schedule, 10);
            repository.create(&schedule, seconds(0)).await.unwrap();
        }
        let tenant = test_schedule("small").tenant;
        let page = repository.list(&tenant, seconds(10), &FAILED, 10, None);
        let schedules = page.await.unwrap().schedules;
        assert_eq!(schedules.len(), 2);
        assert!(schedules.iter().all(|s| s.request.target.input.is_empty()));
    }

    /// Entries that are out of date or cannot be read are left out, and the
    /// list goes on after them.
    #[tokio::test]
    async fn bad_entries_do_not_end_the_list() {
        let (store, repository) = new_repository();
        for (name, at) in [("a", 50), ("b", 40), ("c", 30), ("d", 20)] {
            let schedule = failed(test_schedule(name), at);
            repository.create(&schedule, seconds(0)).await.unwrap();
        }
        let (a, b, c) = (test_schedule("a"), test_schedule("b"), test_schedule("c"));
        overwrite(&store, &a, attribute::SCHEDULE, "{".into()).await;
        // As if the index still had the entry of an earlier failure.
        overwrite(&store, &b, attribute::FAILED_ORDER, (-41_000).into()).await;
        let delivered = r#"{"attempts":1,"last_error":null,"state":{"Delivered":{"at":1}}}"#;
        overwrite(&store, &c, attribute::PROGRESS, delivered.into()).await;
        let pages = list_failed(&repository, "acme", 60, None, 1).await;
        assert_eq!(pages.concat(), ["d"]);
        assert!(pages.len() >= 4);
    }

    #[tokio::test]
    async fn a_position_that_has_expired_ends_the_list() {
        let (_, repository) = new_repository();
        let schedule = failed(test_schedule("a"), 10);
        repository.create(&schedule, seconds(0)).await.unwrap();
        let after = ListPosition {
            time: seconds(10),
            name: schedule.name,
        };
        let page = repository
            .list(&schedule.tenant, seconds(200), &FAILED, 10, Some(&after))
            .await
            .unwrap();
        assert!(page.schedules.is_empty() && page.next.is_none());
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
        let (store, repository) = new_repository();
        let mut schedule = recurring("a");
        schedule.progress.run.as_mut().unwrap().last = Some(PastRun {
            time: seconds(700),
            attempts: 1,
            finished_at: seconds(701),
            error: None,
        });
        repository.create(&schedule, seconds(0)).await.unwrap();
        assert_eq!(get(&repository, "a", 0).await.unwrap().schedule, schedule);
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
    }

    /// A recurring schedule can go on for years, and its input must not expire
    /// before it.
    #[tokio::test]
    async fn an_input_is_kept_for_as_long_as_its_schedule_goes_on() {
        let (store, repository) = new_repository();
        let mut schedule = recurring("a");
        schedule.request.target.input = "x".repeat(LARGE_INPUT + 1);
        repository.create(&schedule, seconds(0)).await.unwrap();
        let input_key = Key::new(key(&schedule).partition, "input#event-a");
        let expiry = async || {
            let input = store.get(&input_key).await.unwrap().unwrap();
            input.attributes[attribute::EXPIRES_AT].as_integer()
        };
        let first_expiry = expiry().await.unwrap();

        let mut stored = get(&repository, "a", 0).await.unwrap();
        let day = 24 * 60 * 60;
        let mut writes = 0;
        for time in (0..100).map(|index| 1000 + index * day) {
            let before = expiry().await.unwrap();
            let progress = Progress::waiting_until(seconds(time));
            stored = repository.update(&stored, progress).await.unwrap();
            let after = expiry().await.unwrap();
            writes += u32::from(before != after);
            assert!(after >= time + 15 * day, "{time}");
        }
        assert!(expiry().await.unwrap() > first_expiry);
        // Writing it for every run would cost as much as the runs themselves.
        assert!((4..=7).contains(&writes), "{writes}");

        let ended = stored.schedule.apply(Event::Cancel, seconds(0)).unwrap();
        repository.update(&stored, ended).await.unwrap();
        let schedule = get(&repository, "a", 0).await.unwrap().schedule;
        assert_eq!(schedule.request.target.input.len(), LARGE_INPUT + 1);
    }

    /// Two writes are needed then, and the second one can fail. Whoever tries
    /// again has to get past the first.
    #[tokio::test]
    async fn an_update_can_be_repeated_after_the_input_was_given_more_time() {
        let (store, repository) = new_repository();
        let mut schedule = recurring("a");
        schedule.request.target.input = "x".repeat(LARGE_INPUT + 1);
        repository.create(&schedule, seconds(0)).await.unwrap();
        let current = get(&repository, "a", 0).await.unwrap();
        let due_at = seconds(100 * 24 * 60 * 60);
        let input = current.input.as_ref().unwrap();
        repository.keep_input(input, due_at).await.unwrap();

        let progress = Progress::waiting_until(due_at);
        let updated = repository.update(&current, progress.clone()).await;
        assert_eq!(updated.unwrap().schedule.progress, progress);

        // Somebody who still has the old version of the schedule is told so.
        let late = repository.update(&current, progress.clone()).await;
        assert_eq!(late.unwrap_err(), KvError::Conflict.into());

        let current = get(&repository, "a", 0).await.unwrap();
        let input = current.input.as_ref().unwrap();
        store.delete(&input.key, &input.version).await.unwrap();
        let later = Progress::waiting_until(seconds(200 * 24 * 60 * 60));
        let result = repository.update(&current, later).await;
        assert!(matches!(result, Err(RepositoryError::Unreadable { .. })));
    }

    async fn list_all(
        repository: &ScheduleRepository,
        tenant: &str,
        now: i64,
        limit: usize,
    ) -> Vec<Schedule> {
        let tenant = tenant.try_into().unwrap();
        let (mut schedules, mut after) = (Vec::new(), None);
        loop {
            let page = repository.list(&tenant, seconds(now), &Listed::All, limit, after.as_ref());
            let page = page.await.unwrap();
            assert!(page.schedules.len() <= limit);
            schedules.extend(page.schedules);
            after = page.next;
            if after.is_none() {
                return schedules;
            }
        }
    }

    #[tokio::test]
    async fn all_schedules_of_a_tenant_are_listed_oldest_first() {
        let (store, repository) = new_repository();
        for (name, created_at) in [("a", 7), ("b", 5), ("c", 5), ("d", 1)] {
            let schedule = Schedule {
                created_at: seconds(created_at),
                ..with_large_input(name)
            };
            repository.create(&schedule, seconds(10)).await.unwrap();
        }
        // Items of other kinds that name the tenant do not belong in the list.
        let keys = crate::repository::ApiKeyRepository::new(store);
        let key = crate::domain::ApiKey {
            hash: crate::domain::KeyHash::of("key"),
            tenant: "acme".try_into().unwrap(),
            created_at: seconds(1),
        };
        keys.add(&key).await.unwrap();

        let stored = get(&repository, "c", 10).await.unwrap();
        let ended = stored.schedule.apply(Event::Cancel, seconds(20)).unwrap();
        repository.update(&stored, ended).await.unwrap();
        for limit in [1, 2, 10] {
            let list = list_all(&repository, "acme", 30, limit).await;
            let names: Vec<_> = list.iter().map(|schedule| schedule.name.as_str()).collect();
            assert_eq!(names, ["d", "b", "c", "a"], "{limit}");
            assert!(list.iter().all(|s| s.request.target.input.is_empty()));
        }
        // The one that has finished is kept for the retention time.
        assert_eq!(list_all(&repository, "acme", 120, 10).await.len(), 3);
        assert!(list_all(&repository, "globex", 30, 10).await.is_empty());
    }

    /// The old input stays, because a server may be about to read it.
    #[tokio::test]
    async fn an_update_gets_an_input_of_its_own() {
        let (store, repository) = new_repository();
        let first = with_large_input("a");
        repository.create(&first, seconds(0)).await.unwrap();
        let old = get(&repository, "a", 0).await.unwrap();
        let mut second = first.clone();
        second.request.target.input = "y".repeat(LARGE_INPUT + 1);
        repository.replace(&old, &second, seconds(1)).await.unwrap();
        let new = get(&repository, "a", 0).await.unwrap();
        assert_eq!(new.schedule, second);
        let key_of = |stored: &StoredSchedule| stored.input.as_ref().unwrap().key.clone();
        assert_ne!(key_of(&old), key_of(&new));
        assert!(store.get(&key_of(&old)).await.unwrap().is_some());

        // Too late, so nothing changes and no input is left behind.
        let mut third = first.clone();
        third.request.target.input = "z".repeat(LARGE_INPUT + 1);
        let late = repository.replace(&old, &third, seconds(2)).await;
        assert_eq!(late, Err(KvError::Conflict.into()));
        assert_eq!(get(&repository, "a", 0).await.unwrap().schedule, second);
        let unused = Key::new(key(&first).partition, "input#event-a#2000");
        assert_eq!(store.get(&unused).await, Ok(None));

        // An update that keeps the input does not write it again.
        let mut fourth = second.clone();
        fourth.request.retry.max_retries = 1;
        repository.replace(&new, &fourth, seconds(3)).await.unwrap();
        let newest = get(&repository, "a", 0).await.unwrap();
        assert_eq!(newest.schedule, fourth);
        assert_eq!(key_of(&newest), key_of(&new));

        // A small one needs no item.
        let small = test_schedule("a");
        repository
            .replace(&newest, &small, seconds(4))
            .await
            .unwrap();
        let stored = get(&repository, "a", 0).await.unwrap();
        assert_eq!(stored.schedule, small);
        assert!(stored.input.is_none());
    }

    #[tokio::test]
    async fn an_update_moves_the_due_time_and_the_host() {
        let (_, repository) = new_repository();
        let first = test_schedule("a");
        repository.create(&first, seconds(0)).await.unwrap();
        let old = get(&repository, "a", 0).await.unwrap();
        let mut second = first.clone();
        second.request.target.url = "https://other.example/".parse().unwrap();
        second.timing_since = seconds(5);
        second.progress = Progress::waiting_until(seconds(77));
        repository.replace(&old, &second, seconds(5)).await.unwrap();
        let found = find_due_anywhere(&repository, 1_000_000).await;
        let mut expected = due(&second, 77);
        expected.target.host = "other.example".to_owned();
        assert_eq!(found, [expected]);
        assert_eq!(get(&repository, "a", 0).await.unwrap().schedule, second);
    }
}
