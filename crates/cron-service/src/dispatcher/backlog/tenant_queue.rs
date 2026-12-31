//! The part of the backlog that belongs to one tenant.
//!
//! A tenant can have several targets, and one of them may be slow and have many
//! events waiting. Each target has a queue of its own here, so that events for
//! the others can go ahead.

use std::collections::{BTreeMap, BTreeSet};

use crate::domain::Timestamp;
use crate::storage::{DueSchedule, DueTarget};

/// The waiting schedules of one tenant, by target.
#[derive(Default)]
pub struct TenantQueue {
    /// Longest due first. No target has an empty set.
    by_target: BTreeMap<DueTarget, BTreeSet<DueSchedule>>,
    /// The number of schedules in all sets together.
    len: usize,
    last_served: Option<DueTarget>,
}

impl TenantQueue {
    /// Returns whether it was not there yet.
    pub fn insert(&mut self, due: DueSchedule) -> bool {
        let queue = self.by_target.entry(due.target.clone()).or_default();
        let is_new = queue.insert(due);
        self.len += usize::from(is_new);
        is_new
    }

    /// The number of schedules of all targets together.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Takes out the first schedule of a target, which has had its turn then.
    pub fn serve(&mut self, target: &DueTarget) -> Option<DueSchedule> {
        self.last_served = Some(target.clone());
        self.take(target, BTreeSet::pop_first)
    }

    /// Whether the turn goes to others before `target`.
    pub fn had_its_turn(&self, target: &DueTarget) -> bool {
        self.last_served.as_ref() >= Some(target)
    }

    /// Gives up the schedule of a target that comes due last, to make room. A
    /// later poll finds it again.
    pub fn pop_last(&mut self, target: &DueTarget) -> Option<DueSchedule> {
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

    /// How many schedules wait for one target. The backlog limits this, so that
    /// a slow target cannot fill it.
    pub fn len_of(&self, target: &DueTarget) -> usize {
        self.by_target.get(target).map_or(0, BTreeSet::len)
    }

    /// The target that has the most.
    pub fn longest(&self) -> Option<DueTarget> {
        let longest = self
            .by_target
            .iter()
            .max_by_key(|(_, queue)| (queue.len(), queue.last()));
        longest.map(|(target, _)| target.clone())
    }

    /// Those that have something waiting.
    #[cfg(test)]
    pub fn targets(&self) -> impl Iterator<Item = &DueTarget> {
        self.by_target.keys()
    }

    /// When the first schedule of a target comes due.
    pub fn first_due(&self, target: &DueTarget) -> Option<Timestamp> {
        Some(self.by_target.get(target)?.first()?.due_at)
    }

    /// Those that have something due at `now`.
    pub fn due_targets(&self, now: Timestamp) -> impl Iterator<Item = &DueTarget> {
        self.firsts()
            .filter(move |due| due.due_at <= now)
            .map(|due| &due.target)
    }

    /// The first schedule of each target.
    pub fn firsts(&self) -> impl Iterator<Item = &DueSchedule> {
        self.by_target.values().filter_map(BTreeSet::first)
    }
}
