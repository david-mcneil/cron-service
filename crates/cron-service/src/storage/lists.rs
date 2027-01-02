//! Lists the schedules of a tenant, one page at a time, and adds up how many it has
//! and how often they run.
//!
//! The schedules of a tenant are spread over the table, so the lists come from
//! indexes. An index can be behind the table, so every schedule is read and
//! checked before it is listed.

use futures_util::future::join_all;
use kv::{Cursor, IndexEntry, IndexQuery, KvError, MAX_INTEGER};

use super::encoding::{decode_item, failed_order, has_expired, to_list_position};
use super::keys::schedule_key;
use super::{
    CREATED_INDEX, FAILED_INDEX, ScheduleStorage, StorageError, UNFINISHED_INDEX, attribute,
};
use crate::domain::{ListPosition, Listed, Name, Schedule, SchedulePage, Timestamp};

/// How many schedules a list call reads at the same time.
const READS_AT_ONCE: usize = 10;

/// How many index entries one step of a count reads, which is the most that a
/// store allows.
const COUNTED_AT_ONCE: usize = 1000;

/// What is counted for a tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Counted {
    /// The runs that its schedules with work left can have in a day.
    RunsPerDay,
    /// All of its schedules that take up room in the store. That includes those
    /// that have expired and that the store has not deleted yet.
    Stored,
}

/// The result of a count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Count {
    pub total: usize,
    /// How many schedules were read for it, which is what it cost.
    pub schedules: usize,
}

/// The lists of a tenant's schedules.
impl ScheduleStorage {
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
    ) -> Result<SchedulePage, StorageError> {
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
                    Err(error @ StorageError::Unreadable { .. }) => {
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

    /// Counts what a tenant has, and stops once that is `enough`. The service
    /// needs this to limit it. The index can be behind the table, so the latest
    /// schedules may be missing.
    pub async fn count(
        &self,
        tenant: &Name,
        counted: Counted,
        enough: usize,
    ) -> Result<Count, StorageError> {
        let index = match counted {
            Counted::RunsPerDay => UNFINISHED_INDEX,
            Counted::Stored => CREATED_INDEX,
        };
        let (mut total, mut schedules, mut cursor) = (0, 0, None);
        while total < enough {
            let page = self
                .store
                .query_index(&IndexQuery {
                    index: index.to_owned(),
                    partition: tenant.as_str().into(),
                    up_to: MAX_INTEGER.into(),
                    limit: COUNTED_AT_ONCE.min(enough - total),
                    cursor,
                })
                .await?;
            schedules += page.entries.len();
            total += page.entries.iter().map(amount_of).sum::<usize>();
            cursor = page.cursor;
            if cursor.is_none() {
                break;
            }
        }
        Ok(Count { total, schedules })
    }

    /// Reads a schedule that an index listed, without its input. Returns `None`
    /// if the entry is out of date.
    async fn load_listed(
        &self,
        entry: &IndexEntry,
        listed: &Listed,
        now: Timestamp,
    ) -> Result<Option<Schedule>, StorageError> {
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
        let time = match listed {
            Listed::All => Some(schedule.created_at),
            Listed::Failed { .. } => schedule.progress.failed_at(),
        };
        let is_current = time.is_some_and(|time| entry.sort == order_of(listed, time).into());
        Ok(is_current.then_some(schedule))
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

/// What an index entry adds to a count. Only one index has the number of runs, and
/// in the other each schedule counts once.
fn amount_of(entry: &IndexEntry) -> usize {
    let runs = entry.included.get(attribute::RUNS_PER_DAY);
    let runs = runs.and_then(|runs| usize::try_from(runs.as_integer()?).ok());
    runs.unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use kv::KvStore;

    use super::super::test_support::*;
    use super::*;
    use crate::domain::{Claim, Failure, Progress, Recurrence, State, Timing, Transition};
    use crate::test_support::{seconds, test_schedule};

    const FAILED: Listed = Listed::Failed { since: None };

    fn failed(schedule: Schedule, at: i64) -> Schedule {
        let state = State::Failed { at: seconds(at) };
        Schedule {
            progress: Progress {
                attempts: 1,
                last_error: Some("no".to_owned()),
                state,
                run: None,
                replaced: None,
                failure: None,
            },
            ..schedule
        }
    }

    /// The names on each page.
    async fn list_failed(
        storage: &ScheduleStorage,
        tenant: &str,
        now: i64,
        since: Option<i64>,
        limit: usize,
    ) -> Vec<Vec<String>> {
        let tenant = tenant.try_into().unwrap();
        let (mut pages, mut after) = (Vec::new(), None);
        loop {
            let since = since.map(seconds);
            let page = storage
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
        let (_, storage) = new_storage();
        for (name, at) in [("a", 10), ("b", 30), ("c", 20), ("d", 20), ("e", 20)] {
            let schedule = failed(test_schedule(name), at);
            storage.create(&schedule, seconds(0)).await.unwrap();
        }
        let mut other = failed(test_schedule("x"), 25);
        other.tenant = "globex".try_into().unwrap();
        storage.create(&other, seconds(0)).await.unwrap();
        for name in ["waiting", "canceled"] {
            storage
                .create(&test_schedule(name), seconds(0))
                .await
                .unwrap();
        }
        let stored = get(&storage, "canceled", 0).await.unwrap();
        let progress = canceled("canceled", 1);
        storage.update(&stored, progress).await.unwrap();

        let list = async |tenant, now, since, limit| {
            list_failed(&storage, tenant, now, since, limit).await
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
        let (_, storage) = new_storage();
        let schedule = test_schedule("a");
        storage.create(&schedule, seconds(0)).await.unwrap();
        let steps = [
            (
                Transition::Claim(Claim {
                    until: seconds(1030),
                    claim_id: "c".to_owned().into(),
                    was_paused: false,
                }),
                0,
            ),
            (Transition::Reject { error: "no".into() }, 1),
        ];
        for (transition, listed) in steps {
            let stored = get(&storage, "a", 1000).await.unwrap();
            let next = stored.schedule.apply(transition, seconds(1000)).unwrap();
            storage.update(&stored, next.progress).await.unwrap();
            let page = storage
                .list(&schedule.tenant, seconds(1000), &FAILED, 10, None)
                .await
                .unwrap();
            assert_eq!(page.schedules.len(), listed);
            for found in page.schedules {
                assert_eq!(found.progress.last_error.as_deref(), Some("no"));
            }
        }
        // Its name is free again after a while, and the next one has not failed.
        storage
            .create(&test_schedule("a"), seconds(1100))
            .await
            .unwrap();
        let empty = [[""; 0]];
        let list = list_failed(&storage, "acme", 1100, Some(0), 10).await;
        assert_eq!(list, empty);
    }

    /// Its last failure can be long ago. It stays in the index then, and is not listed.
    #[tokio::test]
    async fn a_recurring_schedule_is_listed_while_it_goes_on() {
        let (_, storage) = new_storage();
        let mut schedule = test_schedule("a");
        schedule.progress.failure = Some(Failure {
            time: seconds(900),
            attempts: 3,
            error: Some("no".to_owned()),
            missed_runs: 0,
            listed_at: seconds(1000),
            is_over: true,
        });
        storage.create(&schedule, seconds(0)).await.unwrap();
        for (now, names) in [(1001, vec!["a"]), (1101, vec![])] {
            assert_eq!(list_failed(&storage, "acme", now, None, 10).await, [names]);
        }
        let stored = get(&storage, "a", 0).await.unwrap();
        let progress = canceled("a", 1);
        storage.update(&stored, progress).await.unwrap();
        let list = list_failed(&storage, "acme", 1001, None, 10).await;
        assert_eq!(list, [[""; 0]]);
    }

    #[tokio::test]
    async fn no_input_is_listed_whatever_its_size() {
        let (_, storage) = new_storage();
        for schedule in [test_schedule("small"), with_large_input("large")] {
            let schedule = failed(schedule, 10);
            storage.create(&schedule, seconds(0)).await.unwrap();
        }
        let tenant = test_schedule("small").tenant;
        let page = storage.list(&tenant, seconds(10), &FAILED, 10, None);
        let schedules = page.await.unwrap().schedules;
        assert_eq!(schedules.len(), 2);
        assert!(schedules.iter().all(|s| s.request.target.input.is_empty()));
    }

    /// Entries that are out of date or cannot be read are left out, and the
    /// list goes on after them.
    #[tokio::test]
    async fn bad_entries_do_not_end_the_list() {
        let (store, storage) = new_storage();
        for (name, at) in [("a", 50), ("b", 40), ("c", 30), ("d", 20)] {
            let schedule = failed(test_schedule(name), at);
            storage.create(&schedule, seconds(0)).await.unwrap();
        }
        let (a, b, c) = (test_schedule("a"), test_schedule("b"), test_schedule("c"));
        overwrite(&store, &a, attribute::SCHEDULE, "{".into()).await;
        // As if the index still had the entry of an earlier failure.
        overwrite(&store, &b, attribute::FAILED_ORDER, (-41_000).into()).await;
        let delivered = r#"{"attempts":1,"last_error":null,"state":{"Delivered":{"at":1}}}"#;
        overwrite(&store, &c, attribute::PROGRESS, delivered.into()).await;
        let pages = list_failed(&storage, "acme", 60, None, 1).await;
        assert_eq!(pages.concat(), ["d"]);
        assert!(pages.len() >= 4);
    }

    #[tokio::test]
    async fn a_position_that_has_expired_ends_the_list() {
        let (_, storage) = new_storage();
        let schedule = failed(test_schedule("a"), 10);
        storage.create(&schedule, seconds(0)).await.unwrap();
        let after = ListPosition {
            time: seconds(10),
            name: schedule.name,
        };
        let page = storage
            .list(&schedule.tenant, seconds(200), &FAILED, 10, Some(&after))
            .await
            .unwrap();
        assert!(page.schedules.is_empty() && page.next.is_none());
    }

    async fn list_all(
        storage: &ScheduleStorage,
        tenant: &str,
        now: i64,
        limit: usize,
    ) -> Vec<Schedule> {
        let tenant = tenant.try_into().unwrap();
        let (mut schedules, mut after) = (Vec::new(), None);
        loop {
            let page = storage.list(&tenant, seconds(now), &Listed::All, limit, after.as_ref());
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
        let (store, storage) = new_storage();
        for (name, created_at) in [("a", 7), ("b", 5), ("c", 5), ("d", 1)] {
            let schedule = Schedule {
                created_at: seconds(created_at),
                ..with_large_input(name)
            };
            storage.create(&schedule, seconds(10)).await.unwrap();
        }
        // Items of other kinds that name the tenant do not belong in the list.
        let keys = crate::storage::ApiKeyStorage::new(store);
        let key = crate::domain::ApiKey {
            hash: crate::domain::KeyHash::of("key"),
            tenant: "acme".try_into().unwrap(),
            created_at: seconds(1),
        };
        keys.add(&key).await.unwrap();

        let stored = get(&storage, "c", 10).await.unwrap();
        let ended = stored
            .schedule
            .apply(Transition::Cancel, seconds(20))
            .unwrap();
        storage.update(&stored, ended.progress).await.unwrap();
        for limit in [1, 2, 10] {
            let list = list_all(&storage, "acme", 30, limit).await;
            let names: Vec<_> = list.iter().map(|schedule| schedule.name.as_str()).collect();
            assert_eq!(names, ["d", "b", "c", "a"], "{limit}");
            assert!(list.iter().all(|s| s.request.target.input.is_empty()));
        }
        // The one that has finished is kept for the retention time.
        assert_eq!(list_all(&storage, "acme", 120, 10).await.len(), 3);
        assert!(list_all(&storage, "globex", 30, 10).await.is_empty());
    }

    #[tokio::test]
    async fn the_schedules_of_a_tenant_and_their_runs_are_counted() {
        let (store, storage) = new_storage();
        // More than one page of the index.
        for index in 0..1005 {
            let schedule = test_schedule(&format!("s{index}"));
            storage.create(&schedule, seconds(0)).await.unwrap();
        }
        let other = Schedule {
            tenant: "other".try_into().unwrap(),
            ..test_schedule("a")
        };
        storage.create(&other, seconds(0)).await.unwrap();
        let tenant = test_schedule("a").tenant;
        let count = async |counted, enough| {
            let count = storage.count(&tenant, counted, enough).await.unwrap();
            (count.total, count.schedules)
        };
        for counted in [Counted::RunsPerDay, Counted::Stored] {
            assert_eq!(count(counted, 2000).await, (1005, 1005));
            assert_eq!(count(counted, 1003).await, (1003, 1003));
        }

        for schedule in ["s1", "s2"] {
            let stored = get(&storage, schedule, 0).await.unwrap();
            let ended = canceled(schedule, 1);
            storage.update(&stored, ended).await.unwrap();
        }
        assert_eq!(count(Counted::RunsPerDay, 2000).await, (1003, 1003));
        assert_eq!(count(Counted::Stored, 2000).await, (1005, 1005));

        // An update makes one of them run every hour.
        let stored = get(&storage, "s4", 0).await.unwrap();
        let mut frequent = stored.schedule.clone();
        frequent.request.timing = Timing::Recurring(Recurrence {
            rule: "rate(1 hour)".to_owned().try_into().unwrap(),
            start: None,
            end: None,
            window_minutes: 0,
        });
        storage
            .replace(&stored, &frequent, seconds(1))
            .await
            .unwrap();
        assert_eq!(count(Counted::RunsPerDay, 2000).await, (1026, 1003));
        assert_eq!(count(Counted::Stored, 2000).await, (1005, 1005));

        // A run changes nothing that the index holds, so it costs no write to it.
        let in_index = async || {
            let item = store.get(&key(&test_schedule("s3"))).await.unwrap();
            let held = [attribute::UNFINISHED_SINCE, attribute::RUNS_PER_DAY];
            held.map(|name| item.as_ref().unwrap().attributes[name].clone())
        };
        let before = in_index().await;
        let stored = get(&storage, "s3", 0).await.unwrap();
        let later = Progress::waiting_until(seconds(5000));
        storage.update(&stored, later).await.unwrap();
        assert_eq!(in_index().await, before);
    }
}
