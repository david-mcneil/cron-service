use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Bound;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::domain::{Name, Timestamp};
use crate::repository::{DueSchedule, DueTarget};
use crate::slots::{Slot, Slots};

/// How many schedules are kept for a tenant or a target, for each delivery that
/// it may have in flight. This many can start one after the other before a poll
/// has to find more.
const WAITING_PER_SLOT: usize = 10;

/// How long a settled entry of the due index is remembered. It covers the time
/// that the index takes to drop it. Forgetting one too early costs a read.
const SETTLED_PAUSE: Duration = Duration::from_secs(10);

/// How often the entries that need not be left alone any more are removed.
const CLEANUP_INTERVAL: Duration = Duration::from_secs(1);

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
    /// No tenant has an empty queue.
    waiting: BTreeMap<Name, TenantQueue>,
    /// The number of schedules in all queues together.
    len: usize,
    /// For each shard, the targets of which it has schedules that could not be
    /// kept.
    cut_short: BTreeMap<u32, BTreeSet<DueTarget>>,
    /// The tenants to look at for the next schedule to start. Those that are
    /// missing here can start nothing before a host has a free slot, and are in
    /// `blocked`. There can be many thousands while a popular host is down, and
    /// going past them for every start would take too long.
    candidates: BTreeSet<Name>,
    /// By host, the tenants that wait for a slot of it.
    blocked: BTreeMap<String, Blocked>,
    /// The turn goes to the next name after this one. Unlike a position in a
    /// list, that stays right whatever polls add in the meantime.
    last_served: Option<Name>,
    max_per_tenant: usize,
    max_per_target: usize,
    tenants: Slots<Name>,
    targets: Slots<DueTarget>,
    /// Those of a host, for all tenants together.
    hosts: Slots<String>,
    not_now: NotNow,
    next_cleanup: Instant,
}

/// The tenants that wait for one host.
struct Blocked {
    tenants: BTreeSet<Name>,
    /// The next one to get a chance is the one after this.
    last: Option<Name>,
}

impl Blocked {
    fn take_next(&mut self) -> Option<Name> {
        let next = next_after(&self.tenants, self.last.as_ref())
            .next()?
            .clone();
        self.tenants.remove(&next);
        self.last = Some(next.clone());
        Some(next)
    }
}

/// All `names` once, beginning after `last`.
fn next_after<'a>(
    names: &'a BTreeSet<Name>,
    last: Option<&Name>,
) -> impl Iterator<Item = &'a Name> {
    let after = last.map_or(Bound::Unbounded, Bound::Excluded);
    let later = names.range::<Name, _>((after, Bound::Unbounded));
    later.chain(names).take(names.len())
}

/// The waiting schedules of one tenant. Each target has a queue of its own, so
/// that one with a long queue does not hide the others.
#[derive(Default)]
struct TenantQueue {
    /// Longest due first. No target has an empty set.
    by_target: BTreeMap<DueTarget, BTreeSet<DueSchedule>>,
    /// The number of schedules in all sets together.
    len: usize,
    last_served: Option<DueTarget>,
}

/// The slots of a tenant, of its target, and of the host for all tenants.
pub type DeliverySlots = (Slot<Name>, Slot<DueTarget>, Slot<String>);

/// Permission to work on one schedule. Dropping it ends the work, and frees the
/// slots unless somebody else still has them.
pub struct Started {
    pub due: DueSchedule,
    not_now: NotNow,
    /// Until when to leave the entry alone after the work has ended.
    until: Option<Instant>,
    slots: Arc<DeliverySlots>,
}

impl TenantQueue {
    /// Returns whether it was not there yet.
    fn insert(&mut self, due: DueSchedule) -> bool {
        let queue = self.by_target.entry(due.target.clone()).or_default();
        let is_new = queue.insert(due);
        self.len += usize::from(is_new);
        is_new
    }

    fn pop_first(&mut self, target: &DueTarget) -> Option<DueSchedule> {
        self.take(target, BTreeSet::pop_first)
    }

    fn pop_last(&mut self, target: &DueTarget) -> Option<DueSchedule> {
        self.take(target, BTreeSet::pop_last)
    }

    fn take(
        &mut self,
        target: &DueTarget,
        pop: fn(&mut BTreeSet<DueSchedule>) -> Option<DueSchedule>,
    ) -> Option<DueSchedule> {
        let queue = self.by_target.get_mut(target)?;
        let due = pop(queue)?;
        if queue.is_empty() {
            self.by_target.remove(target);
        }
        self.len -= 1;
        Some(due)
    }

    fn len_of(&self, target: &DueTarget) -> usize {
        self.by_target.get(target).map_or(0, BTreeSet::len)
    }

    fn longest(&self) -> Option<DueTarget> {
        let longest = self
            .by_target
            .iter()
            .max_by_key(|(_, queue)| (queue.len(), queue.last()));
        longest.map(|(target, _)| target.clone())
    }

    fn targets(&self) -> impl Iterator<Item = &DueTarget> {
        self.by_target.keys()
    }

    /// The first schedule of each target.
    fn firsts(&self) -> impl Iterator<Item = &DueSchedule> {
        self.by_target.values().filter_map(BTreeSet::first)
    }
}

impl Backlog {
    pub fn new(slots_per_tenant: usize, slots_per_target: usize, slots_per_host: usize) -> Self {
        Self {
            waiting: BTreeMap::new(),
            len: 0,
            cut_short: BTreeMap::new(),
            candidates: BTreeSet::new(),
            blocked: BTreeMap::new(),
            last_served: None,
            max_per_tenant: slots_per_tenant.saturating_mul(WAITING_PER_SLOT),
            max_per_target: slots_per_target.saturating_mul(WAITING_PER_SLOT),
            tenants: Slots::new(slots_per_tenant),
            targets: Slots::new(slots_per_target),
            hosts: Slots::new(slots_per_host),
            not_now: NotNow::default(),
            next_cleanup: Instant::now(),
        }
    }

    /// The number of schedules that have not started.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Adds what a poll found.
    pub fn add(&mut self, found: impl IntoIterator<Item = DueSchedule>) {
        let now = Instant::now();
        for due in found {
            if self.not_now.contains(&due, now) {
                continue;
            }
            let target = due.target.clone();
            let queue = self.waiting.entry(target.tenant.clone()).or_default();
            if !queue.insert(due) {
                continue;
            }
            self.len += 1;
            self.candidates.insert(target.tenant.clone());
            let too_long = if queue.len_of(&target) > self.max_per_target {
                Some(target)
            } else if queue.len > self.max_per_tenant {
                // Makes room at the expense of the target that has the most.
                queue.longest()
            } else {
                None
            };
            if let Some(target) = too_long {
                // This may be another one than `due`, and from another shard.
                if let Some(dropped) = queue.pop_last(&target) {
                    self.len -= 1;
                    let cut_short = self.cut_short.entry(dropped.shard).or_default();
                    cut_short.insert(target);
                }
            }
        }
    }

    /// Whether a target has run out of waiting schedules although the shard has
    /// more, so that slots may be idle until the next poll of it.
    pub fn has_run_dry(&self, shard: u32) -> bool {
        self.cut_short
            .get(&shard)
            .into_iter()
            .flatten()
            .any(|target| {
                !self.has_waiting(target)
                    && self.tenants.has_free(&target.tenant)
                    && self.targets.has_free(target)
                    && self.hosts.has_free(&target.host)
            })
    }

    fn has_waiting(&self, target: &DueTarget) -> bool {
        self.waiting
            .get(&target.tenant)
            .is_some_and(|queue| queue.by_target.contains_key(target))
    }

    /// To be called before each poll of a shard, which answers what
    /// `has_run_dry` asked.
    pub fn prepare_for_poll(&mut self, shard: u32) {
        if let Some(mut cut_short) = self.cut_short.remove(&shard) {
            cut_short.retain(|target| self.has_waiting(target));
            if !cut_short.is_empty() {
                self.cut_short.insert(shard, cut_short);
            }
        }
        // Going through all of them for every shard would be wasteful.
        let now = Instant::now();
        if now >= self.next_cleanup {
            self.next_cleanup = now + CLEANUP_INTERVAL;
            self.not_now.forget_old(now);
        }
    }

    /// When the next schedule comes due that is not due at `now`. Goes through
    /// all candidates.
    pub fn next_due(&self, now: Timestamp) -> Option<Timestamp> {
        // A target whose first one is already due waits for a slot, and what
        // it has behind that one does not matter yet.
        self.candidates
            .iter()
            .filter_map(|tenant| self.waiting.get(tenant))
            .flat_map(TenantQueue::firsts)
            .map(|due| due.due_at)
            .filter(|due_at| *due_at > now)
            .min()
    }

    /// The next schedule to deliver at `now`. Tenants below their limit take
    /// turns.
    pub fn next_to_deliver(&mut self, now: Timestamp) -> Option<Started> {
        loop {
            let has_new_candidates = self.unblock();
            let started = self.start_next(now);
            if started.is_some() || !has_new_candidates {
                return started;
            }
        }
    }

    /// Makes one tenant for each host that has a free slot a candidate. Returns
    /// whether there was any. It may be unable to use the slot, for example
    /// because it is at its own limit, so the caller has to come back for the
    /// next one.
    fn unblock(&mut self) -> bool {
        let mut any = false;
        self.blocked.retain(|host, blocked| {
            if self.hosts.has_free(host)
                && let Some(tenant) = blocked.take_next()
            {
                self.candidates.insert(tenant);
                any = true;
            }
            !blocked.tenants.is_empty()
        });
        any
    }

    fn start_next(&mut self, now: Timestamp) -> Option<Started> {
        let mut found = None;
        let mut cannot_start = Vec::new();
        for tenant in next_after(&self.candidates, self.last_served.as_ref()) {
            let Some(queue) = self.waiting.get(tenant) else {
                cannot_start.push(tenant.clone());
                continue;
            };
            if self.tenants.has_free(tenant)
                && let Some(target) = self.next_target(queue, now)
            {
                found = Some(target.clone());
                break;
            }
            if self.waits_for_hosts(queue, now) {
                cannot_start.push(tenant.clone());
            }
        }
        for tenant in cannot_start {
            self.candidates.remove(&tenant);
            for target in self
                .waiting
                .get(&tenant)
                .into_iter()
                .flat_map(TenantQueue::targets)
            {
                let blocked = self.blocked.entry(target.host.clone());
                // Whoever has just been served comes last here too.
                let blocked = blocked.or_insert_with(|| Blocked {
                    tenants: BTreeSet::new(),
                    last: self.last_served.clone(),
                });
                blocked.tenants.insert(tenant.clone());
            }
        }
        let target = found?;
        let slots = (
            self.tenants.try_take(&target.tenant)?,
            self.targets.try_take(&target)?,
            self.hosts.try_take(&target.host)?,
        );

        let queue = self.waiting.get_mut(&target.tenant)?;
        let due = queue.pop_first(&target)?;
        self.len -= 1;
        queue.last_served = Some(target.clone());
        if queue.len == 0 {
            self.waiting.remove(&target.tenant);
            self.candidates.remove(&target.tenant);
        }
        self.last_served = Some(target.tenant);
        self.not_now.lock().insert(due.clone(), None);
        Some(Started {
            due,
            not_now: self.not_now.clone(),
            until: None,
            slots: Arc::new(slots),
        })
    }

    fn has_free(&self, target: &DueTarget) -> bool {
        self.targets.has_free(target) && self.hosts.has_free(&target.host)
    }

    /// Whether a tenant can start nothing until a host has a free slot, whatever
    /// else happens.
    fn waits_for_hosts(&self, queue: &TenantQueue, now: Timestamp) -> bool {
        queue
            .firsts()
            .all(|due| due.due_at <= now && !self.hosts.has_free(&due.target.host))
    }

    /// The target of a tenant that has the fewest deliveries in flight, among
    /// those with something due and a free slot. Slow targets have many in
    /// flight, so even several of them together do not hold up the others.
    /// Targets with equally many take turns.
    fn next_target<'a>(&self, queue: &'a TenantQueue, now: Timestamp) -> Option<&'a DueTarget> {
        queue
            .firsts()
            .filter(|due| due.due_at <= now && self.has_free(&due.target))
            .map(|due| &due.target)
            // The first of the lowest wins, and they come in order, so the turn
            // goes to the next one after the last.
            .min_by_key(|target| {
                let had_its_turn = queue.last_served.as_ref() >= Some(*target);
                (self.targets.in_use(target), had_its_turn)
            })
    }
}

impl Started {
    /// A share of the slots, for work that may go on after this has ended.
    pub fn slots(&self) -> Arc<DeliverySlots> {
        self.slots.clone()
    }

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

    /// Without a limit for a host.
    fn backlog_with(per_tenant: usize, per_target: usize) -> Backlog {
        Backlog::new(per_tenant, per_target, usize::MAX)
    }

    fn due(tenant: &str, id: u32) -> DueSchedule {
        DueSchedule {
            due_at: seconds(id.into()),
            key: Key::new(format!("schedule#{tenant}#{id}"), "schedule"),
            target: DueTarget {
                tenant: name(tenant),
                host: "one.example".to_owned(),
            },
            shard: 0,
        }
    }

    fn due_at_host(tenant: &str, host: &str, id: u32) -> DueSchedule {
        let mut due = due(tenant, id);
        due.target.host = host.to_owned();
        due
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
        let mut backlog = backlog_with(10, 10);
        backlog.add(all(&[("a", 1), ("a", 2), ("a", 3), ("b", 4)]));
        assert_eq!(
            started(&start_all(&mut backlog)),
            all(&[("a", 1), ("b", 4), ("a", 2), ("a", 3)])
        );
    }

    #[test]
    fn the_length_counts_what_is_waiting() {
        let mut backlog = backlog_with(1, 1);
        let found: Vec<_> = (1..=30).map(|id| due("a", id)).collect();
        backlog.add(found.clone());
        // The rest did not fit.
        assert_eq!(backlog.len(), WAITING_PER_SLOT);
        backlog.add(found[..5].to_vec());
        assert_eq!(backlog.len(), WAITING_PER_SLOT);
        backlog.add(all(&[("b", 1)]));
        assert_eq!(backlog.len(), WAITING_PER_SLOT + 1);
        let running = start_all(&mut backlog);
        assert_eq!(running.len(), 2);
        assert_eq!(backlog.len(), WAITING_PER_SLOT - 1);
    }

    #[test]
    fn nothing_starts_before_it_is_due() {
        let mut backlog = backlog_with(1, 1);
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
        let mut backlog = backlog_with(1, 1);
        backlog.add(all(&[("a", 1), ("a", 2), ("b", 1)]));
        let first = start_all(&mut backlog);
        assert_eq!(started(&first), all(&[("a", 1), ("b", 1)]));
        drop(first);
        assert_eq!(started(&start_all(&mut backlog)), all(&[("a", 2)]));
    }

    #[test]
    fn what_is_in_progress_does_not_start_again() {
        let mut backlog = backlog_with(10, 10);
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
        let mut backlog = backlog_with(10, 10);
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
        backlog.prepare_for_poll(0);
        assert!(backlog.not_now.lock().is_empty());
    }

    #[test]
    fn a_tenant_keeps_its_oldest_schedules_and_asks_for_more() {
        let mut backlog = backlog_with(1, 1);
        backlog.add((0..30).rev().map(|id| due("a", id)));
        assert_eq!(backlog.waiting[&name("a")].len, WAITING_PER_SLOT);
        for id in 0..WAITING_PER_SLOT as u32 {
            assert!(!backlog.has_run_dry(0));
            assert_eq!(backlog.next_to_deliver(LATER).unwrap().due, due("a", id));
        }
        assert!(backlog.has_run_dry(0));
        // If the poll finds nothing more, there is no reason for another.
        backlog.prepare_for_poll(0);
        assert!(!backlog.has_run_dry(0));
    }

    #[test]
    fn a_target_at_its_limit_does_not_hold_up_the_others() {
        let mut backlog = backlog_with(3, 2);
        backlog.add((0..100).map(|id| due_at_host("a", "bad", id)));
        backlog.add([due_at_host("a", "good", 200)]);
        let first = start_all(&mut backlog);
        let hosts: Vec<_> = first.iter().map(|s| s.due.target.host.as_str()).collect();
        assert_eq!(hosts, ["bad", "good", "bad"]);
        // The same host of another tenant has its own limit.
        backlog.add([due_at_host("b", "bad", 300)]);
        assert_eq!(start_all(&mut backlog).len(), 1);
    }

    /// Many tenants can use the same service, and it can be down.
    #[test]
    fn a_host_at_its_limit_does_not_hold_up_other_hosts() {
        let mut backlog = Backlog::new(10, 10, 2);
        for tenant in ["a", "b", "c", "d"] {
            backlog.add([due_at_host(tenant, "bad", 1), due_at_host(tenant, "bad", 2)]);
        }
        let mut running = start_all(&mut backlog);
        assert_eq!(running.len(), 2);
        assert!(backlog.candidates.is_empty());
        backlog.add([due_at_host("d", "good", 3)]);
        assert_eq!(
            started(&start_all(&mut backlog)),
            [due_at_host("d", "good", 3)]
        );

        // The tenants take turns at the slots of the host too.
        let mut served = Vec::new();
        while !running.is_empty() {
            served.push(running.remove(0).due.clone());
            running.extend(start_all(&mut backlog));
        }
        let tenants: Vec<_> = served
            .iter()
            .map(|due| due.target.tenant.as_str())
            .collect();
        assert_eq!(tenants, ["a", "b", "c", "d", "a", "b", "c", "d"]);
        assert!(backlog.blocked.is_empty());
    }

    /// Together, the bad targets could use every slot of the tenant.
    #[test]
    fn many_bad_targets_do_not_hold_up_a_good_one() {
        let mut backlog = backlog_with(4, 2);
        for host in ["bad1", "bad2", "bad3", "bad4", "bad5"] {
            backlog.add((0..100).map(|id| due_at_host("a", host, id)));
        }
        let mut running = start_all(&mut backlog);
        assert_eq!(running.len(), 4);
        // The next poll fills the queue again, up to the tenant's limit. What
        // is due for the good target gets in all the same.
        backlog.add((100..200).map(|id| due_at_host("a", "bad1", id)));
        backlog.add((100..200).map(|id| due_at_host("a", "bad2", id)));
        backlog.add([due_at_host("a", "good", 200)]);
        assert_eq!(backlog.waiting[&name("a")].len, 4 * WAITING_PER_SLOT);
        // With more bad targets than slots, all of them have few deliveries in
        // flight. The good one still gets its turn.
        let served = (0..6).any(|_| {
            running.remove(0);
            running.push(backlog.next_to_deliver(LATER).unwrap());
            running[3].due.target.host == "good"
        });
        assert!(served);
    }

    #[test]
    fn only_the_shards_that_have_more_are_polled_sooner() {
        let mut backlog = backlog_with(1, 1);
        let mut found: Vec<_> = (0..WAITING_PER_SLOT as u32 + 2)
            .map(|id| due("a", id))
            .collect();
        // Shard 1 has the two latest, and those have no room.
        let latest = found.len() - 2;
        found[latest..].iter_mut().for_each(|due| due.shard = 1);
        found.reverse();
        backlog.add(found);
        while backlog.next_to_deliver(LATER).is_some() {}
        assert!(!backlog.has_run_dry(0));
        assert!(backlog.has_run_dry(1));
        backlog.prepare_for_poll(0);
        assert!(backlog.has_run_dry(1));
        backlog.prepare_for_poll(1);
        assert!(!backlog.has_run_dry(1));
    }

    #[test]
    fn a_slot_is_in_use_until_everybody_has_let_go() {
        let mut backlog = backlog_with(1, 1);
        backlog.add(all(&[("a", 1), ("a", 2)]));
        let first = backlog.next_to_deliver(LATER).unwrap();
        let slots = first.slots();
        first.settled();
        assert!(backlog.next_to_deliver(LATER).is_none());
        drop(slots);
        assert!(backlog.next_to_deliver(LATER).is_some());
    }

    /// Otherwise a target that hangs would make the server poll faster.
    #[test]
    fn a_target_without_a_free_slot_has_not_run_dry() {
        let mut backlog = backlog_with(20, 1);
        backlog.add((0..30).map(|id| due("a", id)));
        for _ in 1..WAITING_PER_SLOT {
            backlog.next_to_deliver(LATER).unwrap();
        }
        let last = backlog.next_to_deliver(LATER).unwrap();
        assert!(!backlog.has_run_dry(0));
        drop(last);
        assert!(backlog.has_run_dry(0));
    }

    proptest! {
        /// Whatever polls add and whenever deliveries end, no limit is passed,
        /// and nothing that could start is left waiting.
        #[test]
        fn limits_hold_and_no_slot_stays_idle(
            steps in prop::collection::vec((0usize..3, 0usize..4, 0usize..8, 0u32..6), 1..200),
            per_host in 1usize..5,
        ) {
            const PER_TENANT: usize = 3;
            const PER_TARGET: usize = 2;
            let mut backlog = Backlog::new(PER_TENANT, PER_TARGET, per_host);
            let mut running: Vec<Started> = Vec::new();
            for (step, (tenant, host, ends, count)) in steps.into_iter().enumerate() {
                let (tenant, host) = (["a", "b", "c"][tenant], ["w", "x", "y", "z"][host]);
                let id = step as u32 * 10;
                backlog.prepare_for_poll(0);
                backlog.add((0..count).map(|n| due_at_host(tenant, host, id + n)));
                if !running.is_empty() {
                    running.remove(ends % running.len());
                }
                running.extend(start_all(&mut backlog));

                let of_tenant = |tenant: &Name| {
                    running.iter().filter(|s| s.due.target.tenant == *tenant).count()
                };
                let of_target = |target: &DueTarget| {
                    running.iter().filter(|s| s.due.target == *target).count()
                };
                let of_host = |host: &str| {
                    running.iter().filter(|s| s.due.target.host == host).count()
                };
                for started in &running {
                    prop_assert!(of_host(&started.due.target.host) <= per_host);
                    prop_assert!(of_tenant(&started.due.target.tenant) <= PER_TENANT);
                    prop_assert!(of_target(&started.due.target) <= PER_TARGET);
                }
                let lens = backlog.waiting.values().map(|queue| queue.len);
                prop_assert_eq!(backlog.len(), lens.sum::<usize>());
                for (tenant, queue) in &backlog.waiting {
                    let lens = queue.by_target.values().map(BTreeSet::len);
                    prop_assert_eq!(queue.len, lens.sum::<usize>());
                    for (target, waiting) in &queue.by_target {
                        prop_assert!(!waiting.is_empty());
                        prop_assert!(
                            of_tenant(tenant) == PER_TENANT
                                || of_target(target) == PER_TARGET
                                || of_host(&target.host) == per_host
                        );
                    }
                }
            }
        }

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
            let mut backlog = backlog_with(LIMIT, LIMIT);
            let mut running: Vec<Started> = Vec::new();
            // For each tenant, who has had a turn while it could have had one.
            let mut passed_by: HashMap<&str, Vec<Name>> = HashMap::new();
            for (step, (tenant, ends, polls)) in steps.into_iter().enumerate() {
                if polls {
                    let id = step as u32 * 10;
                    backlog.prepare_for_poll(0);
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
                            let count = running.iter().filter(|s| s.due.target.tenant == tenant).count();
                            backlog.waiting.contains_key(&tenant) && count < LIMIT
                        })
                        .collect();
                    let Some(next) = backlog.next_to_deliver(LATER) else {
                        prop_assert!(may_start.is_empty(), "idle: {may_start:?}");
                        break;
                    };
                    let served = next.due.target.tenant.clone();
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
