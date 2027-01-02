//! The window in which a caller allows an event to start, and the choice of a
//! moment in it.
//!
//! Callers name a minute, and many of them name the same one, such as midnight.
//! The service picks the second, so that not everything happens at the first one.
//! A caller who does not need the exact minute can give a window, and the service
//! then spreads the events over that.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::Timestamp;

/// How far ahead a caller can place an event or the start of a recurring
/// schedule. Pending schedules take up storage until they finish, and a time
/// beyond this is probably a mistake. A `cron` rule can have its first run
/// later, such as one for 29 February.
const MAX_AHEAD: Duration = Duration::from_secs(366 * 24 * 60 * 60);

pub(super) const MINUTE: Duration = Duration::from_secs(60);

const MAX_LENGTH: Duration = Duration::from_secs(24 * 60 * 60);

/// How long after a window closes a request for it is still accepted. Callers
/// can only give whole minutes, so somebody who means "now" is late by up to
/// one minute. The other one allows for clock differences and for the time the
/// request takes to arrive.
const LATE_REQUEST_GRACE: Duration = Duration::from_secs(2 * 60);

/// Time kept free at the end of a window, so that an event is still on time
/// when another server has to take over the shard it is in.
pub const END_MARGIN: Duration = Duration::from_secs(30);

/// The period in which an event should be delivered. One without a length is for
/// the minute that begins at its start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    start: Timestamp,
    end: Timestamp,
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WindowError {
    #[error("the time window is longer than 24 hours")]
    TooLong,
    #[error("the scheduled time is in the past")]
    Closed,
    #[error("the scheduled time is more than 366 days ahead")]
    TooFarAhead,
    #[error("the schedule would never run")]
    NeverRuns,
}

impl Window {
    pub fn new(start: Timestamp, length: Duration) -> Result<Self, WindowError> {
        if length > MAX_LENGTH {
            return Err(WindowError::TooLong);
        }
        Ok(Self {
            start,
            end: start.plus(length),
        })
    }

    pub fn start(&self) -> Timestamp {
        self.start
    }

    pub fn length(&self) -> Duration {
        self.end.since(self.start)
    }

    /// Checks that an event in this window can still be scheduled at `now`.
    pub fn check_open(&self, now: Timestamp) -> Result<(), WindowError> {
        if now > self.end.plus(LATE_REQUEST_GRACE) {
            Err(WindowError::Closed)
        } else {
            self.check_not_too_far(now)
        }
    }

    /// Refuses a time that is so far ahead that it is probably a mistake. The
    /// start of a recurring schedule only has to pass this check, because it
    /// may be in the past.
    pub fn check_not_too_far(&self, now: Timestamp) -> Result<(), WindowError> {
        if self.start > now.plus(MAX_AHEAD) {
            Err(WindowError::TooFarAhead)
        } else {
            Ok(())
        }
    }

    /// Picks when the event of a request that comes at `now` fires, given a `fraction`
    /// from 0 to 1. Spreading events keeps schedules that share a popular time, such as
    /// midnight, from all being delivered at once.
    pub fn fire_time(&self, now: Timestamp, fraction: f64) -> Timestamp {
        let end = if !self.length().is_zero() {
            self.end
        } else if now < self.start {
            self.start.plus(MINUTE)
        } else {
            // Somebody who means "now" names the minute that has begun. Such events are
            // as spread out as the calls that create them.
            return self.start;
        };
        let earliest = self.start.max(now.min(end));
        let available = end.since(earliest);
        // A short window keeps half its length, so that it still spreads.
        let margin = END_MARGIN.min(available / 2);
        earliest.plus((available - margin).mul_f64(fraction.clamp(0.0, 1.0)))
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn at(seconds: i64) -> Timestamp {
        Timestamp::from_millis(seconds * 1000)
    }

    #[test]
    fn limits_the_length() {
        assert!(Window::new(at(0), MAX_LENGTH).is_ok());
        assert_eq!(
            Window::new(at(0), MAX_LENGTH + MINUTE),
            Err(WindowError::TooLong)
        );
    }

    #[test]
    fn accepts_requests_until_shortly_after_the_window_closes() {
        let window = Window::new(at(1000), MINUTE).unwrap();
        assert_eq!(window.check_open(at(0)), Ok(()));
        assert_eq!(window.check_open(at(1060 + 120)), Ok(()));
        assert_eq!(window.check_open(at(1060 + 121)), Err(WindowError::Closed));
    }

    #[test]
    fn limits_how_far_ahead_the_window_is() {
        let window = Window::new(at(0).plus(MAX_AHEAD), MINUTE).unwrap();
        assert_eq!(window.check_open(at(0)), Ok(()));
        assert_eq!(window.check_open(at(-1)), Err(WindowError::TooFarAhead));
    }

    #[test]
    fn without_a_window_events_are_spread_over_half_of_their_minute() {
        let minute = Window::new(at(1020), Duration::ZERO).unwrap();
        for (fraction, seconds) in [(0.0, 0), (0.5, 15), (1.0, 30)] {
            assert_eq!(minute.fire_time(at(1019), fraction), at(1020 + seconds));
        }
    }

    #[test]
    fn an_event_for_the_minute_that_has_begun_fires_at_once() {
        let minute = Window::new(at(1020), Duration::ZERO).unwrap();
        for now in [1020, 1050, 1100] {
            assert_eq!(minute.fire_time(at(now), 0.9), at(1020));
        }
    }

    #[test]
    fn fire_times_cover_the_window_except_its_last_30_seconds() {
        let window = Window::new(at(1000), 10 * MINUTE).unwrap();
        assert_eq!(window.fire_time(at(0), 0.0), at(1000));
        assert_eq!(window.fire_time(at(0), 1.0), at(1000 + 600 - 30));
    }

    #[test]
    fn a_window_that_is_already_open_uses_the_time_left() {
        let window = Window::new(at(1000), 10 * MINUTE).unwrap();
        assert_eq!(window.fire_time(at(1300), 0.0), at(1300));
    }

    proptest! {
        #[test]
        fn fire_times_are_always_inside_the_window(
            start in 0i64..10_000_000,
            length in 0u64..86_400_000,
            now in 0i64..200_000_000,
            fraction in 0.0f64..1.0,
        ) {
            let window =
                Window::new(Timestamp::from_millis(start), Duration::from_millis(length)).unwrap();
            let length = match window.length() {
                Duration::ZERO => MINUTE,
                length => length,
            };
            let fire_time = window.fire_time(Timestamp::from_millis(now), fraction);
            prop_assert!(fire_time >= window.start);
            prop_assert!(fire_time <= window.start.plus(length));
        }
    }
}
