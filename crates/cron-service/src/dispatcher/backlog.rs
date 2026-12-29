use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use kv::Key;

use super::tenants::{TenantSlot, TenantSlots};
use crate::domain::Name;
use crate::repository::{DuePage, DueSchedule};

/// The due schedules that the last poll found and that have not started yet.
///
/// Keeping them means that the next one can start as soon as another finishes,
/// without asking the store again. Tenants take turns, so a tenant with many
/// due events does not hold up the others. The contents may be out of date and
/// can be lost: every schedule is read again before it is claimed, and one
/// that never starts is found by a later poll.
pub struct Backlog {
    waiting: VecDeque<(Name, VecDeque<DueSchedule>)>,
    to_postpone: VecDeque<DueSchedule>,
    has_full_page: bool,
    /// Tenants that were at their limit at some moment since the last poll.
    turned_away: HashSet<Name>,
    tenants: TenantSlots,
    in_progress: InProgress,
}

/// Permission to work on one schedule. Dropping it ends the work.
pub struct Started {
    pub due: DueSchedule,
    _key: InProgressKey,
    _slot: Option<TenantSlot>,
}

impl Backlog {
    pub fn new(max_per_tenant: usize) -> Self {
        Self {
            waiting: VecDeque::new(),
            to_postpone: VecDeque::new(),
            has_full_page: false,
            turned_away: HashSet::new(),
            tenants: TenantSlots::new(max_per_tenant),
            in_progress: InProgress::default(),
        }
    }

    /// Replaces the contents with what a new poll found.
    ///
    /// A full page may hide schedules of other tenants that are due later. If
    /// something on such a page has waited since the last poll because its
    /// tenant was at its limit, it is put off to uncover what is behind it. Otherwise waiting costs nothing and needs no write.
    pub fn replace(&mut self, pages: Vec<DuePage>) {
        let waited: HashSet<Key> = std::mem::take(&mut self.waiting)
            .into_iter()
            .flat_map(|(_, schedules)| schedules)
            .chain(std::mem::take(&mut self.to_postpone))
            .map(|due| due.key)
            .collect();
        let turned_away = std::mem::take(&mut self.turned_away);
        self.has_full_page = pages.iter().any(|page| page.is_full);

        for page in pages {
            for due in page.schedules {
                // The index can still list what this worker is working on.
                if self.in_progress.contains(&due.key) {
                    continue;
                }
                let is_in_the_way =
                    page.is_full && waited.contains(&due.key) && turned_away.contains(&due.tenant);
                if is_in_the_way {
                    self.to_postpone.push_back(due);
                } else {
                    self.add(due);
                }
            }
        }
    }

    fn add(&mut self, due: DueSchedule) {
        match self
            .waiting
            .iter_mut()
            .find(|(name, _)| *name == due.tenant)
        {
            Some((_, schedules)) => schedules.push_back(due),
            None => self
                .waiting
                .push_back((due.tenant.clone(), VecDeque::from([due]))),
        }
    }

    /// Whether everything found has started although the last poll did not see
    /// all that is due.
    pub fn needs_poll(&self) -> bool {
        self.has_full_page && self.waiting.is_empty()
    }

    /// The next schedule to deliver, from the next tenant that is below its
    /// limit.
    pub fn next_to_deliver(&mut self) -> Option<Started> {
        for _ in 0..self.waiting.len() {
            let (tenant, mut schedules) = self.waiting.pop_front()?;
            let slot = self.tenants.try_take(&tenant);
            if slot.is_none() {
                self.turned_away.insert(tenant.clone());
            }
            let due = slot.is_some().then(|| schedules.pop_front()).flatten();
            if !schedules.is_empty() {
                self.waiting.push_back((tenant, schedules));
            }
            if let Some(due) = due {
                return Some(self.start(due, slot));
            }
        }
        None
    }

    pub fn next_to_postpone(&mut self) -> Option<Started> {
        let due = self.to_postpone.pop_front()?;
        Some(self.start(due, None))
    }

    fn start(&self, due: DueSchedule, slot: Option<TenantSlot>) -> Started {
        Started {
            _key: self.in_progress.add(due.key.clone()),
            due,
            _slot: slot,
        }
    }
}

/// The schedules that this worker is working on. Starting one twice would be
/// harmless and wasteful, above all when the store is slow and each schedule
/// stays in progress for several polls.
#[derive(Clone, Default)]
struct InProgress(Arc<Mutex<HashSet<Key>>>);

struct InProgressKey {
    key: Key,
    all: InProgress,
}

impl InProgress {
    fn contains(&self, key: &Key) -> bool {
        self.lock().contains(key)
    }

    fn add(&self, key: Key) -> InProgressKey {
        self.lock().insert(key.clone());
        InProgressKey {
            key,
            all: self.clone(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, HashSet<Key>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for InProgressKey {
    fn drop(&mut self) {
        self.all.lock().remove(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{name, seconds};

    fn due(tenant: &str, id: u32) -> DueSchedule {
        DueSchedule {
            key: Key::new(format!("schedule#{tenant}#{id}"), "schedule"),
            tenant: name(tenant),
            due_at: seconds(0),
        }
    }

    fn page(is_full: bool, schedules: &[(&str, u32)]) -> Vec<DuePage> {
        let schedules = schedules.iter().map(|(tenant, id)| due(tenant, *id));
        vec![DuePage {
            schedules: schedules.collect(),
            is_full,
        }]
    }

    fn start_all(backlog: &mut Backlog) -> Vec<Started> {
        std::iter::from_fn(|| backlog.next_to_deliver()).collect()
    }

    fn keys(started: &[Started]) -> Vec<&str> {
        started
            .iter()
            .map(|started| started.due.key.partition.as_str())
            .collect()
    }

    #[test]
    fn tenants_take_turns() {
        let mut backlog = Backlog::new(10);
        backlog.replace(page(false, &[("a", 1), ("a", 2), ("a", 3), ("b", 1)]));
        assert_eq!(
            keys(&start_all(&mut backlog)),
            [
                "schedule#a#1",
                "schedule#b#1",
                "schedule#a#2",
                "schedule#a#3"
            ]
        );
    }

    #[test]
    fn a_tenant_at_its_limit_waits_and_then_continues() {
        let mut backlog = Backlog::new(1);
        backlog.replace(page(false, &[("a", 1), ("a", 2), ("b", 1)]));
        let first = start_all(&mut backlog);
        assert_eq!(keys(&first), ["schedule#a#1", "schedule#b#1"]);
        assert!(backlog.next_to_deliver().is_none());
        drop(first);
        assert_eq!(keys(&start_all(&mut backlog)), ["schedule#a#2"]);
    }

    #[test]
    fn what_is_in_progress_does_not_start_again() {
        let mut backlog = Backlog::new(10);
        backlog.replace(page(false, &[("a", 1)]));
        let first = start_all(&mut backlog);
        backlog.replace(page(false, &[("a", 1)]));
        assert!(start_all(&mut backlog).is_empty());
        drop(first);
        backlog.replace(page(false, &[("a", 1)]));
        assert_eq!(start_all(&mut backlog).len(), 1);
    }

    #[test]
    fn schedules_are_postponed_only_when_they_hide_others() {
        let found = [("a", 1), ("a", 2)];
        for is_full in [false, true] {
            let mut backlog = Backlog::new(1);
            backlog.replace(page(is_full, &found));
            let _first = start_all(&mut backlog);
            // Just found, so it may still get its turn.
            assert!(backlog.next_to_postpone().is_none());
            backlog.replace(page(is_full, &found));
            assert_eq!(backlog.next_to_postpone().is_some(), is_full);
        }
    }

    #[test]
    fn another_poll_is_needed_once_a_full_page_has_started() {
        let mut backlog = Backlog::new(1);
        backlog.replace(page(true, &[("a", 1), ("a", 2)]));
        let first = start_all(&mut backlog);
        assert!(!backlog.needs_poll());
        drop(first);
        let _second = start_all(&mut backlog);
        assert!(backlog.needs_poll());
        backlog.replace(page(false, &[]));
        assert!(!backlog.needs_poll());
    }
}
