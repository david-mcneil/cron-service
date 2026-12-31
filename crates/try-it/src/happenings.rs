//! What has happened since the page last asked.
//!
//! The page draws the present state from the table. That does not show requests,
//! which can begin and end between two looks, so they are collected here.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, PoisonError};

use cron_service::try_it::SimulatedClock;
use serde::Serialize;

use crate::targets::Outcome;

/// The end of something has the same `id` as its beginning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Happening {
    /// A server answered a caller. The page chose the `id`.
    Answered { id: u64, status: u16, body: String },
    /// The server was killed before it answered a caller.
    Unanswered { id: u64 },
    /// A server sent a request to a target.
    Sent {
        id: u64,
        server: usize,
        url: String,
        headers: Vec<(String, String)>,
        body: String,
    },
    /// A request to a target ended.
    Ended { id: u64, outcome: Outcome },
    /// A server that was asked to stop has stopped.
    Stopped { server: usize },
}

/// A happening with its time in milliseconds since 1970.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TimedHappening {
    pub at: i64,
    #[serde(flatten)]
    pub happening: Happening,
}

pub struct Happenings {
    clock: SimulatedClock,
    last_id: AtomicU64,
    new: Mutex<Vec<TimedHappening>>,
}

impl Happenings {
    pub fn new(clock: SimulatedClock) -> Self {
        Self {
            clock,
            last_id: AtomicU64::new(0),
            new: Mutex::default(),
        }
    }

    /// An ID for a request to a target.
    pub fn next_id(&self) -> u64 {
        self.last_id.fetch_add(1, Relaxed) + 1
    }

    pub fn add(&self, happening: Happening) {
        let at = self.clock.now();
        let mut new = self.new.lock().unwrap_or_else(PoisonError::into_inner);
        new.push(TimedHappening { at, happening });
    }

    /// Those since the last call.
    pub fn take(&self) -> Vec<TimedHappening> {
        std::mem::take(&mut self.new.lock().unwrap_or_else(PoisonError::into_inner))
    }
}
