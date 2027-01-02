//! The backlog: the events that a server has found and not started. This module
//! also picks the next one to start.
//!
//! A server can only have a limited number of deliveries in progress. When more
//! events are due, one tenant with thousands of them, or with a target that
//! does not answer, must not make the events of the others late. The slots and
//! turns in this module prevent that. A slot is permission to have one delivery
//! in progress. Of the files, `turns` decides which tenant is next,
//! `tenant_queue` holds what one tenant has waiting, `not_now` remembers
//! what must not be started again yet, and `pauses` which endpoints keep failing.
//!
//! A server asks for the next event thousands of times per second, while many
//! thousands of tenants can have something waiting. An answer therefore only
//! looks at tenants that have something due, and of those that cannot start it,
//! only at as many as there are slots.

mod not_now;
mod pauses;
mod tenant_queue;
mod turns;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use crate::domain::{EventId, Name, Timestamp};
use crate::random::Random;
use crate::slots::{Slot, Slots};
use crate::storage::{DueItem, DueTarget};

use not_now::{NotNow, Reason};
pub use pauses::FailedEvent;
use pauses::Pauses;
use tenant_queue::TenantQueue;
use turns::Turns;

/// How many schedules are kept for a tenant or a target, for each delivery that
/// it may have in flight. This many can start one after the other before a poll
/// has to find more.
const WAITING_PER_SLOT: usize = 10;

/// How long a settled entry of the due index is remembered. It covers the time
/// that the index takes to drop it. Forgetting one too early costs a read.
const SETTLED_PAUSE: Duration = Duration::from_secs(10);

/// How often the entries that need not be left alone any more are removed.
const CLEANUP_INTERVAL: Duration = Duration::from_secs(1);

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
    /// When the first schedule of each target can start. This is when it comes due, or
    /// when its endpoint can be tried again if that is later. Those whose time had come
    /// when somebody last asked for the next one are missing here, and their tenants are
    /// in `turns`.
    upcoming: BTreeSet<(Timestamp, DueTarget)>,
    /// How many schedules each tenant has waiting, to find the one with the most.
    by_length: BTreeSet<(usize, Name)>,
    /// The targets of which not every schedule could be kept, each with the
    /// shards that have the others.
    cut_short: BTreeMap<DueTarget, BTreeSet<u32>>,
    /// The shards that have schedules for which the backlog had no room.
    left_over: BTreeSet<u32>,
    turns: Turns,
    /// The most schedules of all tenants together.
    limit: usize,
    max_per_tenant: usize,
    max_per_target: usize,
    tenants: Slots<Name>,
    targets: Slots<DueTarget>,
    /// Those of a host, for all tenants together.
    hosts: Slots<String>,
    not_now: NotNow,
    pauses: Pauses,
    /// What attempts have shown about their endpoints since somebody last asked for the
    /// next schedule.
    results: Results,
    random: Arc<Random>,
    next_cleanup: Instant,
}

/// Collects what became of the events that were started. Attempts add to this, and the
/// backlog takes it.
type Results = Arc<Mutex<Vec<(DueItem, AttemptResult)>>>;

enum AttemptResult {
    /// The target has accepted the event or refused it for good.
    Answered,
    /// Another attempt may help. `is_try` says whether the endpoint was paused when this
    /// one began.
    Failed { event: EventId, is_try: bool },
    /// Another server could reach the endpoint.
    WorksElsewhere,
    /// The work on an event that tried a paused endpoint is over.
    TryEnded,
}

/// What a [`Backlog`] may start and keep.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub slots_per_tenant: usize,
    pub slots_per_target: usize,
    pub slots_per_host: usize,
    /// The most schedules that are kept for all tenants together.
    pub waiting: usize,
}

/// The slots of a tenant, of its target, and of the host for all tenants.
pub type DeliverySlots = (Slot<Name>, Slot<DueTarget>, Slot<String>);

/// Permission to work on one schedule. Dropping it ends the work, and frees the
/// slots unless somebody else still has them.
pub struct Started {
    pub due: DueItem,
    not_now: NotNow,
    /// Why to leave the entry alone after the work has ended.
    afterwards: Option<Reason>,
    slots: Arc<DeliverySlots>,
    results: Results,
    /// The last events that have failed at the endpoint, if it is paused and this one
    /// tries it.
    failed_before: Option<Vec<FailedEvent>>,
    held_until: Option<Timestamp>,
}

impl Backlog {
    pub fn new(limits: Limits, random: Arc<Random>) -> Self {
        let Limits {
            slots_per_tenant,
            slots_per_target,
            slots_per_host,
            waiting,
        } = limits;
        Self {
            waiting: BTreeMap::new(),
            len: 0,
            upcoming: BTreeSet::new(),
            by_length: BTreeSet::new(),
            cut_short: BTreeMap::new(),
            left_over: BTreeSet::new(),
            turns: Turns::default(),
            limit: waiting,
            max_per_tenant: slots_per_tenant.saturating_mul(WAITING_PER_SLOT),
            max_per_target: slots_per_target.saturating_mul(WAITING_PER_SLOT),
            tenants: Slots::new(slots_per_tenant),
            targets: Slots::new(slots_per_target),
            hosts: Slots::new(slots_per_host),
            not_now: NotNow::default(),
            pauses: Pauses::default(),
            results: Results::default(),
            random,
            next_cleanup: Instant::now(),
        }
    }

    /// The number of schedules that have not started.
    pub fn len(&self) -> usize {
        self.len
    }

    /// The number of endpoints that are paused because they keep failing.
    pub fn paused_endpoints(&self) -> usize {
        self.pauses.paused()
    }

    #[cfg(feature = "try-it")]
    pub fn paused_targets(&self) -> Vec<DueTarget> {
        self.pauses.targets().cloned().collect()
    }

    /// Whether the event of a schedule that a poll found waits for this server to
    /// attempt it. If not, it is being delivered, or was a moment ago, or its endpoint is
    /// paused.
    pub fn is_waiting(&self, due: &DueItem) -> bool {
        self.not_now.is_waiting(due, Instant::now()) && !self.pauses.is_paused(due)
    }

    /// Adds what a poll found.
    pub fn add(&mut self, found: impl IntoIterator<Item = DueItem>) {
        let now = Instant::now();
        for due in found {
            // While events wait, every poll finds them again.
            let queue = self.waiting.get(&due.target.tenant);
            if queue.is_some_and(|queue| queue.contains(&due)) || self.not_now.contains(&due, now) {
                continue;
            }
            let target = due.target.clone();
            self.change(&target, |queue| queue.insert(due));
            if self.len > self.limit {
                self.make_room(&target.tenant);
            }
            if let Some(target) = self.too_long(target) {
                // This may be another one than `due`, and from another shard. The events
                // for a paused endpoint have time until the next regular poll.
                if let Some(dropped) = self.give_up_one(&target)
                    && !self.pauses.is_paused(&dropped)
                {
                    let shards = self.cut_short.entry(target).or_default();
                    shards.insert(dropped.shard);
                }
            }
        }
    }

    /// Gives one up of the tenant that has the most waiting. Every tenant thereby
    /// keeps something, however much the others have. If nobody has more than
    /// `newest`, whose schedule was the last to come, that one gives way.
    fn make_room(&mut self, newest: &Name) {
        let of_newest = self.waiting.get(newest).map_or(0, TenantQueue::len);
        let most = self.by_length.last().filter(|(len, _)| *len > of_newest);
        let tenant = most.map_or(newest, |(_, tenant)| tenant);
        let queue = self.waiting.get(tenant);
        if let Some(target) = queue.and_then(TenantQueue::longest)
            && let Some(dropped) = self.give_up_one(&target)
        {
            self.left_over.insert(dropped.shard);
        }
    }

    /// Makes room at the expense of a target. What waits for a paused endpoint goes first,
    /// so that it does not push out the events for the others. Otherwise it is what comes
    /// due last.
    fn give_up_one(&mut self, target: &DueTarget) -> Option<DueItem> {
        let queue = self.waiting.get(&target.tenant)?;
        let paused = match self.pauses.has_paused(target) {
            true => queue.items(target).rfind(|due| self.pauses.is_paused(due)),
            false => None,
        };
        let dropped = paused.or_else(|| queue.items(target).next_back())?.clone();
        self.change(target, |queue| queue.remove(&dropped));
        Some(dropped)
    }

    /// Changes what a target has waiting, and everything that follows from it.
    fn change<T>(&mut self, target: &DueTarget, change: impl FnOnce(&mut TenantQueue) -> T) -> T {
        let first_start = self.first_start(target);
        let queue = self.waiting.entry(target.tenant.clone()).or_default();
        let len = queue.len();
        let result = change(queue);
        let new_len = queue.len();
        if new_len == 0 {
            self.waiting.remove(&target.tenant);
            self.turns.remove(&target.tenant);
        }
        if new_len != len {
            self.len = self.len - len + new_len;
            self.by_length.remove(&(len, target.tenant.clone()));
            if new_len > 0 {
                self.by_length.insert((new_len, target.tenant.clone()));
            }
        }
        self.update_upcoming(target, first_start);
        result
    }

    /// When the first schedule of a target can start, as far as its time and the pauses
    /// decide that. `None` if all of them wait for the end of a try.
    fn first_start(&self, target: &DueTarget) -> Option<Timestamp> {
        let mut items = self.waiting.get(&target.tenant)?.items(target);
        if self.pauses.has_paused(target) {
            items.filter_map(|due| self.pauses.start_of(due)).min()
        } else {
            items.next().map(|due| due.due_at)
        }
    }

    /// Puts a target whose first schedule could start at `before` where it belongs now.
    fn update_upcoming(&mut self, target: &DueTarget, before: Option<Timestamp>) {
        let first_start = self.first_start(target);
        if first_start == before {
            return;
        }
        if let Some(time) = before {
            self.upcoming.remove(&(time, target.clone()));
        }
        if let Some(time) = first_start {
            self.upcoming.insert((time, target.clone()));
        }
    }

    /// Pauses the endpoints that keep failing, and ends the pauses of those that work
    /// again.
    fn take_results(&mut self, now: Timestamp) {
        let results = std::mem::take(&mut *lock(&self.results));
        for (due, result) in results {
            // This is the usual case, and it comes thousands of times per second.
            if matches!(result, AttemptResult::Answered) && !self.pauses.has_trouble(&due) {
                continue;
            }
            let before = self.first_start(&due.target);
            match result {
                AttemptResult::Answered => self.pauses.answered(&due, now),
                AttemptResult::Failed { event, is_try } => {
                    let vary = |pause| self.random.around(pause);
                    self.pauses.failed(&due, event, is_try, now, vary);
                }
                AttemptResult::WorksElsewhere => self.pauses.works_elsewhere(&due),
                AttemptResult::TryEnded => self.pauses.end_try(&due),
            }
            self.update_upcoming(&due.target, before);
        }
    }

    /// The target that has to give one up, after `target` got another one.
    fn too_long(&self, target: DueTarget) -> Option<DueTarget> {
        let queue = self.waiting.get(&target.tenant)?;
        if queue.len_of(&target) > self.max_per_target {
            Some(target)
        } else if queue.len() > self.max_per_tenant {
            // Makes room at the expense of the target that has the most.
            queue.longest()
        } else {
            None
        }
    }

    /// The shards that have more, although slots may be idle until the next poll
    /// of them: either a target has run out of waiting schedules, or the backlog
    /// had no room and is half empty by now. Some shards can come twice.
    pub fn dry_shards(&self) -> impl Iterator<Item = u32> {
        let has_room = self.len <= self.limit / 2;
        let left_over = self.left_over.iter().filter(move |_| has_room);
        let cut_short = self.cut_short.iter();
        let run_dry = cut_short.filter(|(target, _)| self.has_run_dry(target));
        run_dry
            .flat_map(|(_, shards)| shards)
            .chain(left_over)
            .copied()
    }

    /// Whether a target has free slots and nothing waiting for them.
    fn has_run_dry(&self, target: &DueTarget) -> bool {
        !has_waiting(&self.waiting, &self.pauses, target)
            && self.tenants.has_free(&target.tenant)
            && self.targets.has_free(target)
            && self.hosts.has_free(&target.host)
    }

    /// To be called before each poll of a shard, which finds what
    /// [`dry_shards`](Self::dry_shards) asked for.
    pub fn prepare_for_poll(&mut self, shard: u32) {
        self.left_over.remove(&shard);
        let (waiting, pauses) = (&self.waiting, &self.pauses);
        self.cut_short.retain(|target, shards| {
            if !has_waiting(waiting, pauses, target) {
                shards.remove(&shard);
            }
            !shards.is_empty()
        });
        // Going through all of them for every shard would be wasteful.
        let now = Instant::now();
        if now >= self.next_cleanup {
            self.next_cleanup = now + CLEANUP_INTERVAL;
            self.not_now.forget_old(now);
            self.pauses.forget_old(now);
        }
    }

    /// When the next schedule can start that has to wait at `now` for its time, or until
    /// its endpoint can be tried again.
    pub fn next_start(&self, now: Timestamp) -> Option<Timestamp> {
        // A target whose first one is already due waits for a slot, and what
        // it has behind that one does not matter yet.
        let mut upcoming = self.upcoming.iter().map(|(time, _)| *time);
        upcoming.find(|time| *time > now)
    }

    /// The next schedule to deliver at `now`. Tenants below their limit take
    /// turns.
    pub fn next_to_deliver(&mut self, now: Timestamp) -> Option<Started> {
        self.take_results(now);
        while let Some((time, _)) = self.upcoming.first()
            && *time <= now
        {
            if let Some((_, target)) = self.upcoming.pop_first() {
                self.turns.add(target.tenant);
            }
        }
        loop {
            let hosts = &self.hosts;
            let has_new_ones = self.turns.unblock(|host| hosts.has_free(host));
            let started = self.start_next(now);
            if started.is_some() || !has_new_ones {
                return started;
            }
        }
    }

    fn start_next(&mut self, now: Timestamp) -> Option<Started> {
        let due = self.find_next(now)?;
        let target = &due.target;
        let slots = (
            self.tenants.try_take(&target.tenant)?,
            self.targets.try_take(target)?,
            self.hosts.try_take(&target.host)?,
        );
        let held_until = self.pauses.held_until(&due);
        let mut failed_before = None;
        if self.pauses.is_paused(&due) {
            let before = self.first_start(target);
            failed_before = self.pauses.begin_try(&due);
            self.update_upcoming(target, before);
        }
        self.change(target, |queue| queue.serve(&due));
        self.turns.served(&target.tenant);
        self.not_now.start(due.clone());
        Some(Started {
            due,
            not_now: self.not_now.clone(),
            afterwards: None,
            slots: Arc::new(slots),
            results: self.results.clone(),
            failed_before,
            held_until,
        })
    }

    /// The next schedule to deliver. Tenants on the way there that have nothing that
    /// could start now, or can start nothing before a host has a free slot, lose
    /// their turn until that changes. What remains are tenants that are at a
    /// limit of their own, and use slots.
    fn find_next(&mut self, now: Timestamp) -> Option<DueItem> {
        let mut found = None;
        let mut cannot_start = Vec::new();
        for tenant in self.turns.in_order() {
            let queue = self.waiting.get(tenant);
            if self.tenants.has_free(tenant)
                && let Some(due) = queue.and_then(|queue| self.next_of(queue, now))
            {
                found = Some(due.clone());
                break;
            }
            let firsts = queue.into_iter().flat_map(|queue| self.firsts(queue, now));
            let hosts: Vec<_> = firsts.map(|due| due.target.host.clone()).collect();
            if !hosts.iter().any(|host| self.hosts.has_free(host)) {
                cannot_start.push((tenant.clone(), hosts));
            }
        }
        // One that only waits for a time has no hosts here, and `upcoming` brings it back.
        for (tenant, hosts) in cannot_start {
            self.turns.block(&tenant, hosts.iter());
        }
        found
    }

    /// For each target of a tenant, the schedule that is next if it could start now as
    /// far as its time and the pauses decide that.
    fn firsts<'a>(
        &self,
        queue: &'a TenantQueue,
        now: Timestamp,
    ) -> impl Iterator<Item = &'a DueItem> {
        queue.targets().filter_map(move |target| {
            let mut due = queue.items(target).take_while(|due| due.due_at <= now);
            if self.pauses.has_paused(target) {
                due.find(|due| self.pauses.start_of(due).is_some_and(|start| start <= now))
            } else {
                due.next()
            }
        })
    }

    /// The next schedule of a tenant. It is for the target that has the fewest deliveries
    /// in flight, among those with a free slot. Slow targets have many in flight, so even
    /// several of them together do not hold up the others. Targets with equally many take
    /// turns.
    fn next_of<'a>(&self, queue: &'a TenantQueue, now: Timestamp) -> Option<&'a DueItem> {
        self.firsts(queue, now)
            .filter(|due| {
                self.targets.has_free(&due.target) && self.hosts.has_free(&due.target.host)
            })
            // The first of the lowest wins, and they come in order, so the turn
            // goes to the next one after the last.
            .min_by_key(|due| {
                let in_use = self.targets.in_use(&due.target);
                (in_use, queue.had_its_turn(&due.target))
            })
    }
}

/// Whether something waits for a target that is not held back by a pause.
fn has_waiting(waiting: &BTreeMap<Name, TenantQueue>, pauses: &Pauses, target: &DueTarget) -> bool {
    let queue = waiting.get(&target.tenant);
    let mut items = queue.into_iter().flat_map(|queue| queue.items(target));
    items.any(|due| !pauses.is_paused(due))
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Started {
    /// A share of the slots, for work that may go on after this has ended.
    pub fn slots(&self) -> Arc<DeliverySlots> {
        self.slots.clone()
    }

    /// Whether the endpoint is paused, and this event tries it.
    pub fn is_try(&self) -> bool {
        self.failed_before.is_some()
    }

    /// The last events that have failed at a paused endpoint. If another server has
    /// delivered one since, somebody has to call
    /// [`works_elsewhere`](Self::works_elsewhere).
    pub fn failed_before(&self) -> &[FailedEvent] {
        self.failed_before.as_deref().unwrap_or_default()
    }

    pub fn works_elsewhere(&self) {
        self.add_result(AttemptResult::WorksElsewhere);
    }

    /// Until when a pause of its endpoint kept this event from starting, if there was one
    /// lately.
    pub fn held_until(&self) -> Option<Timestamp> {
        self.held_until
    }

    /// The target has accepted the event, or refused it for good.
    pub fn target_answered(&self) {
        self.add_result(AttemptResult::Answered);
    }

    /// The attempt has failed, and another one may help.
    pub fn target_failed(&self, event: EventId) {
        let is_try = self.is_try();
        self.add_result(AttemptResult::Failed { event, is_try });
    }

    fn add_result(&self, result: AttemptResult) {
        lock(&self.results).push((self.due.clone(), result));
    }

    /// Ends the work on an entry that is out of date from now on.
    pub fn settled(self) {
        self.handled_for(SETTLED_PAUSE);
    }

    /// Ends the work, because another server has claimed the schedule for this long.
    pub fn claimed_for(self, time: Duration) {
        self.handled_for(time);
    }

    fn handled_for(mut self, time: Duration) {
        self.afterwards = Some(Reason::Handled(Instant::now() + time));
    }

    /// Ends the work on an event that still waits, and ignores this entry for a while.
    /// If the schedule comes due at another time, that is another entry, which is not
    /// affected.
    pub fn leave_alone_for(mut self, pause: Duration) {
        self.afterwards = Some(Reason::LeftAlone(Instant::now() + pause));
    }
}

impl Drop for Started {
    fn drop(&mut self) {
        if self.is_try() {
            self.add_result(AttemptResult::TryEnded);
        }
        self.not_now.end(&self.due, self.afterwards);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use kv::Key;
    use proptest::prelude::*;

    use super::*;
    use crate::test_support::{name, seconds};

    /// When everything in these tests is due, unless they say otherwise.
    const LATER: Timestamp = Timestamp::from_millis(i64::MAX);

    fn limits(per_tenant: usize, per_target: usize, per_host: usize) -> Limits {
        Limits {
            slots_per_tenant: per_tenant,
            slots_per_target: per_target,
            slots_per_host: per_host,
            waiting: usize::MAX,
        }
    }

    fn new_backlog(limits: Limits) -> Backlog {
        Backlog::new(limits, Arc::new(Random::from_seed(1)))
    }

    /// Without a limit for a host.
    fn backlog_with(per_tenant: usize, per_target: usize) -> Backlog {
        new_backlog(limits(per_tenant, per_target, usize::MAX))
    }

    fn due(tenant: &str, id: u32) -> DueItem {
        DueItem {
            due_at: seconds(id.into()),
            key: Key::new(format!("schedule~{tenant}~{id}"), "schedule"),
            target: DueTarget {
                tenant: name(tenant),
                host: "one.example".to_owned(),
            },
            path_hash: "a".to_owned(),
            shard: 0,
        }
    }

    fn due_at_path(path: &str, id: u32) -> DueItem {
        DueItem {
            path_hash: path.to_owned(),
            ..due("a", id)
        }
    }

    fn due_at_host(tenant: &str, host: &str, id: u32) -> DueItem {
        let mut due = due(tenant, id);
        due.target.host = host.to_owned();
        due
    }

    fn has_run_dry(backlog: &Backlog, shard: u32) -> bool {
        backlog.dry_shards().any(|dry| dry == shard)
    }

    fn all(found: &[(&str, u32)]) -> Vec<DueItem> {
        found.iter().map(|(tenant, id)| due(tenant, *id)).collect()
    }

    fn start_all(backlog: &mut Backlog) -> Vec<Started> {
        std::iter::from_fn(|| backlog.next_to_deliver(LATER)).collect()
    }

    fn started(started: &[Started]) -> Vec<DueItem> {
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
        assert_eq!(backlog.next_start(seconds(0)), Some(seconds(1)));

        let first = backlog.next_to_deliver(seconds(1)).unwrap();
        assert_eq!(first.due, due("a", 1));
        // The second of "a" is due, but has to wait for the first to end. No
        // passing of time changes that, so the next one to look at is "b".
        assert!(backlog.next_to_deliver(seconds(2)).is_none());
        assert_eq!(backlog.next_start(seconds(2)), Some(seconds(3)));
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

    /// Starts what can start at `now`, and has all of it fail. Returns how much that was.
    fn start_and_fail(backlog: &mut Backlog, now: Timestamp) -> usize {
        let running: Vec<_> = std::iter::from_fn(|| backlog.next_to_deliver(now)).collect();
        for started in &running {
            started.target_failed(started.due.key.partition.clone().into());
        }
        running.len()
    }

    #[test]
    fn one_event_at_a_time_tries_an_endpoint_that_keeps_failing() {
        let mut backlog = backlog_with(10, 10);
        backlog.add((0..50).map(|id| due("a", id)));
        assert_eq!(start_and_fail(&mut backlog, seconds(100)), 10);
        assert_eq!(start_and_fail(&mut backlog, seconds(100)), 0);
        // Another tenant has nothing to do with it, and can use the same host.
        backlog.add([due("b", 1)]);
        assert!(backlog.next_to_deliver(seconds(100)).is_some());

        let try_at = backlog.next_start(seconds(100)).unwrap();
        assert!((104..=106).contains(&try_at.since(seconds(0)).as_secs()));
        let first = backlog.next_to_deliver(try_at).unwrap();
        assert!(backlog.next_to_deliver(try_at).is_none());
        // It came to nothing without a request, for example because the event was too old.
        drop(first);
        let second = backlog.next_to_deliver(try_at).unwrap();
        second.target_answered();
        // It works again. One of the ten slots of the target is in use.
        assert_eq!(start_all(&mut backlog).len(), 9);
    }

    #[test]
    fn a_paused_endpoint_does_not_hold_up_others_at_the_same_host() {
        let mut backlog = backlog_with(10, 10);
        backlog.add((0..10).map(|id| due_at_path("down", id)));
        assert_eq!(start_and_fail(&mut backlog, seconds(50)), 10);
        assert!(backlog.next_to_deliver(seconds(50)).is_none());
        // There is only room for a hundred, and these have waited for longer.
        backlog.add((10..200).map(|id| due_at_path("down", id)));
        backlog.add((300..310).map(|id| due_at_path("works", id)));

        // While one event tries the first endpoint, the second has the other slots.
        let now = seconds(400);
        let running: Vec<_> = std::iter::from_fn(|| backlog.next_to_deliver(now)).collect();
        let down = running.iter().filter(|s| s.due.path_hash == "down").count();
        assert_eq!((down, running.len()), (1, 10));
        // What had no room is of no use before the pause ends.
        assert!(!has_run_dry(&backlog, 0));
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

        let retry = DueItem {
            due_at: seconds(2),
            ..first.clone()
        };
        backlog.add([first, retry.clone()]);
        assert_eq!(started(&start_all(&mut backlog)), [retry]);

        tokio::time::sleep(SETTLED_PAUSE).await;
        backlog.prepare_for_poll(0);
        assert!(backlog.not_now.is_empty());
    }

    #[test]
    fn a_tenant_keeps_its_oldest_schedules_and_asks_for_more() {
        let mut backlog = backlog_with(1, 1);
        backlog.add((0..30).rev().map(|id| due("a", id)));
        assert_eq!(backlog.waiting[&name("a")].len(), WAITING_PER_SLOT);
        for id in 0..WAITING_PER_SLOT as u32 {
            assert!(!has_run_dry(&backlog, 0));
            assert_eq!(backlog.next_to_deliver(LATER).unwrap().due, due("a", id));
        }
        assert!(has_run_dry(&backlog, 0));
        // If the poll finds nothing more, there is no reason for another.
        backlog.prepare_for_poll(0);
        assert!(!has_run_dry(&backlog, 0));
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
        let mut backlog = new_backlog(limits(10, 10, 2));
        for tenant in ["a", "b", "c", "d"] {
            backlog.add([due_at_host(tenant, "bad", 1), due_at_host(tenant, "bad", 2)]);
        }
        let mut running = start_all(&mut backlog);
        assert_eq!(running.len(), 2);
        assert!(backlog.turns.in_order().next().is_none());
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
        assert!(!backlog.turns.has_blocked());
    }

    #[test]
    fn a_full_backlog_keeps_something_of_every_tenant() {
        let mut backlog = new_backlog(Limits {
            waiting: 10,
            ..limits(10, 10, usize::MAX)
        });
        backlog.add((0..30).map(|id| due("a", id)));
        assert_eq!(backlog.len(), 10);
        backlog.add((100..103).map(|id| due("b", id)));
        backlog.add([due("c", 200)]);
        let lens: Vec<_> = backlog.waiting.values().map(TenantQueue::len).collect();
        assert_eq!(lens, [6, 3, 1]);
        // Tenant "a" has kept its oldest.
        let first = backlog.next_to_deliver(LATER).unwrap();
        assert_eq!(first.due, due("a", 0));

        // Nobody has more than the last one to come.
        let mut backlog = new_backlog(Limits {
            waiting: 2,
            ..limits(10, 10, usize::MAX)
        });
        backlog.add(all(&[("c", 1), ("b", 2), ("a", 3)]));
        assert_eq!(
            started(&start_all(&mut backlog)),
            all(&[("b", 2), ("c", 1)])
        );
    }

    #[test]
    fn a_full_backlog_asks_for_more_once_it_is_half_empty() {
        let mut backlog = new_backlog(Limits {
            waiting: 4,
            ..limits(10, 10, usize::MAX)
        });
        backlog.add((0..5).map(|id| DueItem {
            shard: id,
            ..due(&format!("t{id}"), id)
        }));
        let mut running = Vec::new();
        for left in [4, 3] {
            assert_eq!((backlog.len(), has_run_dry(&backlog, 4)), (left, false));
            running.push(backlog.next_to_deliver(LATER).unwrap());
        }
        assert!(has_run_dry(&backlog, 4));
        // The others have nothing that is missing here.
        assert!((0..4).all(|shard| !has_run_dry(&backlog, shard)));
        backlog.prepare_for_poll(4);
        assert!(!has_run_dry(&backlog, 4));
    }

    /// The next event is asked for thousands of times per second.
    #[test]
    fn tenants_that_have_to_wait_are_not_looked_at() {
        let mut backlog = new_backlog(limits(2, 1, 1));
        for id in 0..100 {
            let tenant = format!("t{id}");
            backlog.add([
                due_at_host(&tenant, "bad", 1),
                due_at_host(&tenant, "good", 200 + id),
            ]);
        }
        assert_eq!(backlog.turns.in_order().count(), 0);
        let first = backlog.next_to_deliver(seconds(100)).unwrap();
        assert_eq!(first.due.target.host, "bad");
        assert!(backlog.next_to_deliver(seconds(100)).is_none());
        // All wait for the bad host or until something else is due.
        assert_eq!(backlog.turns.in_order().count(), 0);
        assert_eq!(backlog.next_start(seconds(100)), Some(seconds(200)));
        let second = backlog.next_to_deliver(seconds(200)).unwrap();
        assert_eq!(second.due, due_at_host("t0", "good", 200));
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
        assert_eq!(backlog.waiting[&name("a")].len(), 4 * WAITING_PER_SLOT);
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
        assert!(!has_run_dry(&backlog, 0));
        assert!(has_run_dry(&backlog, 1));
        backlog.prepare_for_poll(0);
        assert!(has_run_dry(&backlog, 1));
        backlog.prepare_for_poll(1);
        assert!(!has_run_dry(&backlog, 1));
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
        assert!(!has_run_dry(&backlog, 0));
        drop(last);
        assert!(has_run_dry(&backlog, 0));
    }

    proptest! {
        /// Whatever polls add and whenever deliveries end, no limit is passed,
        /// and nothing that could start is left waiting.
        #[test]
        fn limits_hold_and_no_slot_stays_idle(
            steps in prop::collection::vec((0usize..3, 0usize..4, 0usize..8, 0u32..6), 1..200),
            per_host in 1usize..5,
            // How far the clock is behind what polls find.
            look_ahead in 0i64..60,
            waiting in 1usize..30,
            // How each event ends: it has failed in three of four cases, so that there
            // are pauses, and in half of them nothing was sent before that.
            endings in prop::collection::vec(0usize..8, 200),
        ) {
            const PER_TENANT: usize = 3;
            const PER_TARGET: usize = 2;
            let mut backlog = new_backlog(Limits {
                waiting,
                ..limits(PER_TENANT, PER_TARGET, per_host)
            });
            let mut running: Vec<Started> = Vec::new();
            for (step, (tenant, host, ends, count)) in steps.into_iter().enumerate() {
                let (tenant, host) = (["a", "b", "c"][tenant], ["w", "x", "y", "z"][host]);
                let id = step as u32 * 10;
                backlog.prepare_for_poll(0);
                backlog.add((0..count).map(|n| DueItem {
                    path_hash: ["p", "q"][n as usize % 2].to_owned(),
                    ..due_at_host(tenant, host, id + n)
                }));
                if !running.is_empty() {
                    let ended = running.remove(ends % running.len());
                    match endings[step] {
                        0 => ended.target_answered(),
                        1 => {}
                        _ => ended.target_failed(ended.due.key.partition.clone().into()),
                    }
                }
                let now = seconds(i64::from(id) - look_ahead);
                running.extend(std::iter::from_fn(|| backlog.next_to_deliver(now)));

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
                    prop_assert!(started.due.due_at <= now);
                    prop_assert!(of_host(&started.due.target.host) <= per_host);
                    prop_assert!(of_tenant(&started.due.target.tenant) <= PER_TENANT);
                    prop_assert!(of_target(&started.due.target) <= PER_TARGET);
                }
                let lens = backlog.waiting.values().map(TenantQueue::len);
                prop_assert_eq!(backlog.len(), lens.sum::<usize>());
                prop_assert!(backlog.len() <= waiting);
                let lens = backlog.waiting.iter().map(|(tenant, queue)| (queue.len(), tenant.clone()));
                prop_assert_eq!(&backlog.by_length, &lens.collect());
                for (tenant, queue) in &backlog.waiting {
                    let lens = queue.targets().map(|target| queue.len_of(target));
                    prop_assert_eq!(queue.len(), lens.sum::<usize>());
                    for target in queue.targets() {
                        prop_assert!(queue.len_of(target) > 0);
                    }
                    for target in queue.targets() {
                        let mut starts = queue.items(target).filter_map(|due| backlog.pauses.start_of(due));
                        prop_assert!(
                            starts.all(|start| start > now)
                                || of_tenant(tenant) == PER_TENANT
                                || of_target(target) == PER_TARGET
                                || of_host(&target.host) == per_host
                        );
                    }
                }
                let starts = backlog.waiting.values().flat_map(|queue| {
                    queue.targets().filter_map(|target| {
                        let items = queue.items(target);
                        items.filter_map(|due| backlog.pauses.start_of(due)).min()
                    })
                });
                let later = starts.filter(|start| *start > now);
                prop_assert_eq!(backlog.next_start(now), later.min());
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
