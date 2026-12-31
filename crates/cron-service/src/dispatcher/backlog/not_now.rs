//! Remembers which schedules a server has to leave alone for the moment,
//! although its polls keep finding them.
//!
//! Polls read the due index, which can be a little behind the table. They can
//! therefore still find a schedule whose event this server is delivering, or
//! has just delivered. Without this file, the server would start work on it
//! again, only to notice after another read that there is nothing to do.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::time::Instant;

use crate::storage::DueSchedule;

/// Bounds the memory used for entries to be left alone.
const MAX_REMEMBERED: usize = 50_000;

/// Entries of the due index that must not start now: those being worked on,
/// which have no time, and those to be left alone until some time.
#[derive(Clone, Default)]
pub struct NotNow(Arc<Mutex<HashMap<DueSchedule, Option<Instant>>>>);

impl NotNow {
    /// Whether what a poll has found must be left alone at `now`.
    pub fn contains(&self, due: &DueSchedule, now: Instant) -> bool {
        match self.lock().get(due) {
            Some(until) => until.is_none_or(|until| now < until),
            None => false,
        }
    }

    /// Adds an entry that is being worked on from now on.
    pub fn start(&self, due: DueSchedule) {
        self.lock().insert(due, None);
    }

    /// The work on an entry has ended. It is left alone until `until`, if that
    /// is given and there is room to remember it.
    pub fn end(&self, due: &DueSchedule, until: Option<Instant>) {
        let mut entries = self.lock();
        if until.is_some() && entries.len() <= MAX_REMEMBERED {
            entries.insert(due.clone(), until);
        } else {
            entries.remove(due);
        }
    }

    /// Frees the memory of the entries that no longer have to be left alone.
    pub fn forget_old(&self, now: Instant) {
        self.lock()
            .retain(|_, until| until.is_none_or(|until| now < until));
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<DueSchedule, Option<Instant>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
