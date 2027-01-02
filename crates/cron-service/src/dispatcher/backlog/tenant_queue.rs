//! The part of the backlog that belongs to one tenant.
//!
//! A tenant can have several targets, and one of them may be slow and have many
//! events waiting. Each target has a queue of its own here, so that events for
//! the others can go ahead.

use std::collections::{BTreeMap, BTreeSet};

use crate::storage::{DueItem, DueTarget};

/// The waiting schedules of one tenant, by target.
#[derive(Default)]
pub struct TenantQueue {
    /// Longest due first. No target has an empty set.
    by_target: BTreeMap<DueTarget, BTreeSet<DueItem>>,
    /// The number of schedules in all sets together.
    len: usize,
    last_served: Option<DueTarget>,
}

impl TenantQueue {
    /// Returns whether it was not there yet.
    pub fn insert(&mut self, due: DueItem) -> bool {
        let queue = self.by_target.entry(due.target.clone()).or_default();
        let is_new = queue.insert(due);
        self.len += usize::from(is_new);
        is_new
    }

    /// The number of schedules of all targets together.
    pub fn len(&self) -> usize {
        self.len
    }

    pub fn contains(&self, due: &DueItem) -> bool {
        let queue = self.by_target.get(&due.target);
        queue.is_some_and(|queue| queue.contains(due))
    }

    /// Takes out a schedule, whose target has had its turn then.
    pub fn serve(&mut self, due: &DueItem) {
        self.last_served = Some(due.target.clone());
        self.remove(due);
    }

    /// Whether the turn goes to others before `target`.
    pub fn had_its_turn(&self, target: &DueTarget) -> bool {
        self.last_served.as_ref() >= Some(target)
    }

    /// Takes out a schedule. If that was to make room, a later poll finds it again.
    pub fn remove(&mut self, due: &DueItem) {
        let Some(queue) = self.by_target.get_mut(&due.target) else {
            return;
        };
        self.len -= usize::from(queue.remove(due));
        if queue.is_empty() {
            self.by_target.remove(&due.target);
        }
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
    pub fn targets(&self) -> impl Iterator<Item = &DueTarget> {
        self.by_target.keys()
    }

    /// What waits for a target, longest due first.
    pub fn items(&self, target: &DueTarget) -> impl DoubleEndedIterator<Item = &DueItem> {
        self.by_target.get(target).into_iter().flatten()
    }
}
