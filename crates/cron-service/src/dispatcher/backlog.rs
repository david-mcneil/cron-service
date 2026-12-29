use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use super::tenant_slots::{TenantSlot, TenantSlots};
use crate::domain::{Name, Timestamp};
use crate::repository::DueSchedule;

/// How many schedules are kept for a tenant, for each delivery that it may
/// have in flight. This many can start one after the other before a poll has
/// to find more.
const WAITING_PER_SLOT: usize = 10;

/// How long a settled entry of the due index is remembered. It covers the time
/// that the index takes to drop it. Forgetting one too early costs a read.
const SETTLED_PAUSE: Duration = Duration::from_secs(10);

/// Bounds the memory used for entries to be left alone.
const MAX_REMEMBERED: usize = 50_000;

/// The schedules that polls have found and that have not started yet. They are
/// due, or will be soon.
///
/// Keeping them means that the next one can start as soon as another finishes,
/// without asking the store again. The contents may be out of date and can be
/// lost: every schedule is read again before it is claimed, and one that never
/// starts is found by a later poll.
///
/// Waiting changes nothing in the store. In particular it does not change when
/// a schedule is due, so waiting cannot delay an event any further.
pub struct Backlog {
    /// The schedules that have been due for longest, up to a fixed number for
    /// each tenant. No tenant has an empty set.
    waiting: BTreeMap<Name, BTreeSet<DueSchedule>>,
    /// Tenants with more schedules than could be kept.
    cut_short: BTreeSet<Name>,
    /// The turn goes to the next name after this one. Unlike a position in a
    /// list, that stays right whatever polls add in the meantime.
    last_served: Option<Name>,
    max_waiting: usize,
    tenants: TenantSlots,
    not_now: NotNow,
}

/// Permission to work on one schedule. Dropping it ends the work.
pub struct Started {
    pub due: DueSchedule,
    not_now: NotNow,
    /// Until when to leave the entry alone after the work has ended.
    until: Option<Instant>,
    _slot: TenantSlot,
}

impl Backlog {
    pub fn new(max_per_tenant: usize) -> Self {
        Self {
            waiting: BTreeMap::new(),
            cut_short: BTreeSet::new(),
            last_served: None,
            max_waiting: max_per_tenant.saturating_mul(WAITING_PER_SLOT),
            tenants: TenantSlots::new(max_per_tenant),
            not_now: NotNow::default(),
        }
    }

    /// Adds what a poll found.
    pub fn add(&mut self, found: impl IntoIterator<Item = DueSchedule>) {
        let now = Instant::now();
        for due in found {
            if self.not_now.contains(&due, now) {
                continue;
            }
            let tenant = due.tenant.clone();
            let waiting = self.waiting.entry(tenant.clone()).or_default();
            waiting.insert(due);
            if waiting.len() > self.max_waiting {
                waiting.pop_last();
                self.cut_short.insert(tenant);
            }
        }
    }

    /// Whether a tenant has run out of waiting schedules although more are
    /// due, so that its slots may be idle until the next poll.
    pub fn has_run_dry(&self) -> bool {
        self.cut_short
            .iter()
            .any(|tenant| !self.waiting.contains_key(tenant))
    }

    /// To be called before each poll, which answers what `has_run_dry` asked.
    pub fn prepare_for_poll(&mut self) {
        self.cut_short
            .retain(|tenant| self.waiting.contains_key(tenant));
        self.not_now.forget_old(Instant::now());
    }

    /// When the next schedule comes due that is not due at `now`.
    pub fn next_due(&self, now: Timestamp) -> Option<Timestamp> {
        // A tenant whose first one is already due waits for a slot, and what
        // it has behind that one does not matter yet.
        self.waiting
            .values()
            .filter_map(|schedules| Some(schedules.first()?.due_at))
            .filter(|due_at| *due_at > now)
            .min()
    }

    /// The next schedule to deliver at `now`. Tenants below their limit take
    /// turns.
    pub fn next_to_deliver(&mut self, now: Timestamp) -> Option<Started> {
        let after = self
            .last_served
            .as_ref()
            .map_or(Bound::Unbounded, Bound::Excluded);
        let later = self.waiting.range::<Name, _>((after, Bound::Unbounded));
        // Going through all of them, and not only up to the last one served,
        // is simpler. The ones after it have just been found to be full.
        let (tenant, slot) = later
            .chain(&self.waiting)
            .filter(|(_, schedules)| schedules.first().is_some_and(|due| due.due_at <= now))
            .find_map(|(tenant, _)| Some((tenant.clone(), self.tenants.try_take(tenant)?)))?;

        let schedules = self.waiting.get_mut(&tenant)?;
        let due = schedules.pop_first()?;
        if schedules.is_empty() {
            self.waiting.remove(&tenant);
        }
        self.last_served = Some(tenant);
        self.not_now.lock().insert(due.clone(), None);
        Some(Started {
            due,
            not_now: self.not_now.clone(),
            until: None,
            _slot: slot,
        })
    }
}

impl Started {
    /// Ends the work on an entry that is out of date from now on.
    pub fn settled(self) {
        self.leave_alone_for(SETTLED_PAUSE);
    }

    /// Ends the work and ignores this entry for a while. If the schedule comes
    /// due at another time, that is another entry, which is not affected.
    pub fn leave_alone_for(mut self, pause: Duration) {
        self.until = Some(Instant::now() + pause);
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        let mut entries = self.not_now.lock();
        if self.until.is_some() && entries.len() <= MAX_REMEMBERED {
            entries.insert(self.due.clone(), self.until);
        } else {
            entries.remove(&self.due);
        }
    }
}

/// Entries of the due index that must not start now: those being worked on,
/// which have no time, and those to be left alone until some time.
#[derive(Clone, Default)]
struct NotNow(Arc<Mutex<HashMap<DueSchedule, Option<Instant>>>>);

impl NotNow {
    fn contains(&self, due: &DueSchedule, now: Instant) -> bool {
        match self.lock().get(due) {
            Some(until) => until.is_none_or(|until| now < until),
            None => false,
        }
    }

    fn forget_old(&self, now: Instant) {
        self.lock()
            .retain(|_, until| until.is_none_or(|until| now < until));
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<DueSchedule, Option<Instant>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use kv::Key;
    use proptest::prelude::*;

    use super::*;
    use crate::test_support::{name, seconds};

    /// When everything in these tests is due, unless they say otherwise.
    const LATER: Timestamp = Timestamp::from_millis(i64::MAX);

    fn due(tenant: &str, id: u32) -> DueSchedule {
        DueSchedule {
            due_at: seconds(id.into()),
            key: Key::new(format!("schedule#{tenant}#{id}"), "schedule"),
            tenant: name(tenant),
        }
    }

    fn all(found: &[(&str, u32)]) -> Vec<DueSchedule> {
        found.iter().map(|(tenant, id)| due(tenant, *id)).collect()
    }

    fn start_all(backlog: &mut Backlog) -> Vec<Started> {
        std::iter::from_fn(|| backlog.next_to_deliver(LATER)).collect()
    }

    fn started(started: &[Started]) -> Vec<DueSchedule> {
        started.iter().map(|started| started.due.clone()).collect()
    }

    #[test]
    fn tenants_take_turns() {
        let mut backlog = Backlog::new(10);
        backlog.add(all(&[("a", 1), ("a", 2), ("a", 3), ("b", 4)]));
        assert_eq!(
            started(&start_all(&mut backlog)),
            all(&[("a", 1), ("b", 4), ("a", 2), ("a", 3)])
        );
    }

    #[test]
    fn nothing_starts_before_it_is_due() {
        let mut backlog = Backlog::new(1);
        backlog.add(all(&[("a", 1), ("a", 2), ("b", 3), ("c", 4)]));
        assert!(backlog.next_to_deliver(seconds(0)).is_none());
        assert_eq!(backlog.next_due(seconds(0)), Some(seconds(1)));

        let first = backlog.next_to_deliver(seconds(1)).unwrap();
        assert_eq!(first.due, due("a", 1));
        // The second of "a" is due, but has to wait for the first to end. No
        // passing of time changes that, so the next one to look at is "b".
        assert!(backlog.next_to_deliver(seconds(2)).is_none());
        assert_eq!(backlog.next_due(seconds(2)), Some(seconds(3)));
        drop(first);
        let second = backlog.next_to_deliver(seconds(2)).unwrap();
        assert_eq!(second.due, due("a", 2));
    }

    #[test]
    fn a_tenant_at_its_limit_waits_and_then_continues() {
        let mut backlog = Backlog::new(1);
        backlog.add(all(&[("a", 1), ("a", 2), ("b", 1)]));
        let first = start_all(&mut backlog);
        assert_eq!(started(&first), all(&[("a", 1), ("b", 1)]));
        drop(first);
        assert_eq!(started(&start_all(&mut backlog)), all(&[("a", 2)]));
    }

    #[test]
    fn what_is_in_progress_does_not_start_again() {
        let mut backlog = Backlog::new(10);
        let found = all(&[("a", 1)]);
        backlog.add(found.clone());
        let first = start_all(&mut backlog);
        backlog.add(found.clone());
        assert!(start_all(&mut backlog).is_empty());
        // The work ended without a result, for example in a panic.
        drop(first);
        backlog.add(found);
        assert_eq!(start_all(&mut backlog).len(), 1);
    }

    /// An index that is slow to drop finished schedules must not crowd out
    /// the others, and a retry must not have to wait for it.
    #[tokio::test(start_paused = true)]
    async fn a_settled_entry_is_ignored_until_the_index_has_dropped_it() {
        let mut backlog = Backlog::new(10);
        let first = due("a", 1);
        backlog.add([first.clone()]);
        backlog.next_to_deliver(LATER).unwrap().settled();
        backlog.add([first.clone()]);
        assert!(start_all(&mut backlog).is_empty());

        let retry = DueSchedule {
            due_at: seconds(2),
            ..first.clone()
        };
        backlog.add([first, retry.clone()]);
        assert_eq!(started(&start_all(&mut backlog)), [retry]);

        tokio::time::sleep(SETTLED_PAUSE).await;
        backlog.prepare_for_poll();
        assert!(backlog.not_now.lock().is_empty());
    }

    #[test]
    fn a_tenant_keeps_its_oldest_schedules_and_asks_for_more() {
        let mut backlog = Backlog::new(1);
        backlog.add((0..30).rev().map(|id| due("a", id)));
        assert_eq!(backlog.waiting[&name("a")].len(), WAITING_PER_SLOT);
        for id in 0..WAITING_PER_SLOT as u32 {
            assert!(!backlog.has_run_dry());
            assert_eq!(backlog.next_to_deliver(LATER).unwrap().due, due("a", id));
        }
        assert!(backlog.has_run_dry());
        // If the poll finds nothing more, there is no reason for another.
        backlog.prepare_for_poll();
        assert!(!backlog.has_run_dry());
    }

    proptest! {
        /// Whatever polls add and whenever deliveries end:
        /// - a slot stays free only if no waiting tenant is below its limit,
        ///   and a tenant at its limit gets no slot;
        /// - nobody is passed over: between two turns of one tenant, every
        ///   other tenant that could have had a turn gets one.
        #[test]
        fn turns_are_fair(
            steps in prop::collection::vec((0usize..5, 0usize..8, any::<bool>()), 1..200),
        ) {
            const LIMIT: usize = 2;
            const SLOTS: usize = 5;
            let tenants = ["a", "b", "c", "d", "e"];
            let mut backlog = Backlog::new(LIMIT);
            let mut running: Vec<Started> = Vec::new();
            // For each tenant, who has had a turn while it could have had one.
            let mut passed_by: HashMap<&str, Vec<Name>> = HashMap::new();
            for (step, (tenant, ends, polls)) in steps.into_iter().enumerate() {
                if polls {
                    let id = step as u32 * 10;
                    backlog.prepare_for_poll();
                    backlog.add((0..3).map(|n| due(tenants[tenant], id + n)));
                }
                if !running.is_empty() {
                    running.remove(ends % running.len());
                }
                while running.len() < SLOTS {
                    let may_start: Vec<_> = tenants
                        .into_iter()
                        .filter(|tenant| {
                            let tenant = name(tenant);
                            let count = running.iter().filter(|s| s.due.tenant == tenant).count();
                            backlog.waiting.contains_key(&tenant) && count < LIMIT
                        })
                        .collect();
                    let Some(next) = backlog.next_to_deliver(LATER) else {
                        prop_assert!(may_start.is_empty(), "idle: {may_start:?}");
                        break;
                    };
                    let served = next.due.tenant.clone();
                    prop_assert!(may_start.contains(&served.as_str()));
                    for tenant in tenants {
                        let others = passed_by.entry(tenant).or_default();
                        if served == name(tenant) || !may_start.contains(&tenant) {
                            others.clear();
                        } else {
                            prop_assert!(!others.contains(&served), "{tenant} was passed over");
                            others.push(served.clone());
                        }
                    }
                    running.push(next);
                }
            }
        }
    }
}
