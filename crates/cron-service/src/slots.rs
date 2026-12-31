//! Limits how much each tenant, target or host can have in progress at the same
//! time. A slot is permission for one delivery or one request.
//!
//! Without this, one tenant with a slow target could use up everything that a
//! server can do at once. `rate_limit` has the other kind of limit, on how
//! often something happens.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Limits how many deliveries or requests each holder, such as a tenant, has in
/// progress.
#[derive(Clone)]
pub struct Slots<K: Hash + Eq> {
    limit: usize,
    /// Holders with nothing in progress have no entry, so the map cannot outgrow
    /// what is in progress.
    in_use: Arc<Mutex<HashMap<K, usize>>>,
}

/// One holder's slot, which is free again when this is dropped.
pub struct Slot<K: Hash + Eq> {
    holder: K,
    slots: Slots<K>,
}

impl<K: Hash + Eq + Clone> Slots<K> {
    /// Each holder can have up to `limit` slots.
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            in_use: Arc::default(),
        }
    }

    /// Takes a slot, or returns `None` if the holder has all that it can have.
    /// Nobody waits here: the backlog keeps the event for later, and the API
    /// refuses the call.
    pub fn try_take(&self, holder: &K) -> Option<Slot<K>> {
        let mut in_use = self.lock();
        let count = in_use.get(holder).copied().unwrap_or(0);
        if count >= self.limit {
            return None;
        }
        in_use.insert(holder.clone(), count + 1);
        Some(Slot {
            holder: holder.clone(),
            slots: self.clone(),
        })
    }
}

impl<K: Hash + Eq> Slots<K> {
    /// How many slots a holder has. The backlog prefers the target with the
    /// fewest.
    pub fn in_use(&self, holder: &K) -> usize {
        self.lock().get(holder).copied().unwrap_or(0)
    }

    /// Whether a holder can take another slot. The backlog passes over those
    /// that cannot.
    pub fn has_free(&self, holder: &K) -> bool {
        self.in_use(holder) < self.limit
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<K, usize>> {
        self.in_use.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<K: Hash + Eq> Drop for Slot<K> {
    fn drop(&mut self) {
        let mut in_use = self.slots.lock();
        if let Some(count) = in_use.get_mut(&self.holder) {
            *count -= 1;
            if *count == 0 {
                in_use.remove(&self.holder);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_holder_has_its_own_limit() {
        let slots = Slots::new(2);
        let first = slots.try_take(&"a");
        let second = slots.try_take(&"a");
        assert!(first.is_some() && second.is_some());
        assert!(slots.try_take(&"a").is_none());
        assert!(slots.try_take(&"b").is_some());

        drop(first);
        assert!(slots.try_take(&"a").is_some());
    }

    #[test]
    fn idle_holders_take_no_memory() {
        let slots = Slots::new(2);
        drop(slots.try_take(&"a"));
        assert!(slots.lock().is_empty());
    }
}
