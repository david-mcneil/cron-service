//! Where the service gets the time from.
//!
//! Much of this service is about time: a schedule is due in an hour, or a claim
//! on it runs out after 30 seconds. The time therefore comes from a trait that
//! tests can implement. A test can then let a day pass in milliseconds, and
//! gets the same result every time.

#[cfg(feature = "server")]
use std::time::{SystemTime, UNIX_EPOCH};

use crate::domain::Timestamp;

/// Where the service gets the time, so that tests can control it.
pub trait Clock: Send + Sync {
    fn now(&self) -> Timestamp;
}

#[cfg(feature = "server")]
pub struct SystemClock;

#[cfg(feature = "server")]
impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        let elapsed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Timestamp::from_millis(elapsed.as_millis() as i64)
    }
}

/// Follows Tokio's timer. If that is paused, as in most tests, both move together
/// and only when every task is waiting, so hours pass in milliseconds.
#[cfg(any(test, feature = "try-it"))]
pub struct TokioClock {
    started: tokio::time::Instant,
    start_time: Timestamp,
}

#[cfg(any(test, feature = "try-it"))]
impl TokioClock {
    pub fn starting_at(start_time: Timestamp) -> Self {
        Self {
            started: tokio::time::Instant::now(),
            start_time,
        }
    }
}

#[cfg(any(test, feature = "try-it"))]
impl Clock for TokioClock {
    fn now(&self) -> Timestamp {
        self.start_time.plus(self.started.elapsed())
    }
}
