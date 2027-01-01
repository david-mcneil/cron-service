//! Remembers which schedules a server has to leave alone for the moment,
//! although its polls keep finding them.
//!
//! A schedule keeps its place in the due index while its event is being delivered,
//! and the index can be a little behind the table. Polls therefore find schedules
//! whose event some server is delivering, or has just delivered. Without this file,
//! the server would start work on them again, only to notice after another read that
//! there is nothing to do.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::time::Instant;

use crate::storage::DueSchedule;

/// Bounds the memory used for entries to be left alone.
const MAX_REMEMBERED: usize = 50_000;

/// Entries of the due index that must not start now.
#[derive(Clone, Default)]
pub struct NotNow(Arc<Mutex<HashMap<DueSchedule, Reason>>>);

/// Why an entry must not start.
#[derive(Debug, Clone, Copy)]
pub enum Reason {
    /// This server is working on it.
    InProgress,
    /// Nothing waits there before then: another server has claimed it, or the work is
    /// done and the index has not dropped it yet.
    Handled(Instant),
    /// It waits, but trying again before then is no use.
    LeftAlone(Instant),
}

impl Reason {
    fn holds_at(self, now: Instant) -> bool {
        match self {
            Self::InProgress => true,
            Self::Handled(until) | Self::LeftAlone(until) => now < until,
        }
    }
}

impl NotNow {
    /// Whether what a poll has found must be left alone at `now`.
    pub fn contains(&self, due: &DueSchedule, now: Instant) -> bool {
        let reason = self.lock().get(due).copied();
        reason.is_some_and(|reason| reason.holds_at(now))
    }

    /// Whether its event waits for an attempt, as far as this server knows.
    pub fn is_waiting(&self, due: &DueSchedule, now: Instant) -> bool {
        let reason = self.lock().get(due).copied();
        reason.is_none_or(|reason| match reason {
            Reason::InProgress | Reason::Handled(_) => !reason.holds_at(now),
            Reason::LeftAlone(_) => true,
        })
    }

    /// Adds an entry that is being worked on from now on.
    pub fn start(&self, due: DueSchedule) {
        self.lock().insert(due, Reason::InProgress);
    }

    /// The work on an entry has ended. It is left alone for the `reason`, if there is
    /// one and there is room to remember it.
    pub fn end(&self, due: &DueSchedule, reason: Option<Reason>) {
        let mut entries = self.lock();
        match reason {
            Some(reason) if entries.len() <= MAX_REMEMBERED => {
                entries.insert(due.clone(), reason);
            }
            _ => {
                entries.remove(due);
            }
        }
    }

    /// Frees the memory of the entries that no longer have to be left alone.
    pub fn forget_old(&self, now: Instant) {
        self.lock().retain(|_, reason| reason.holds_at(now));
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<DueSchedule, Reason>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
