//! Example schedules and other values that the unit tests share.

use std::time::Duration;

use crate::domain::{
    Name, Progress, Request, RetryPolicy, Schedule, Target, Timestamp, Timing, Window, Zone,
};

pub fn seconds(seconds: i64) -> Timestamp {
    Timestamp::from_millis(seconds * 1000)
}

pub fn name(text: &str) -> Name {
    text.try_into().unwrap()
}

/// A request for delivery within a minute of `start`.
pub fn test_request(start: Timestamp) -> Request {
    Request {
        timing: Timing::Once(Window::new(start, Duration::from_secs(60)).unwrap()),
        zone: Zone::UTC,
        target: Target {
            url: "https://example.com/hook".parse().unwrap(),
            input: "{}".to_owned(),
        },
        retry: RetryPolicy {
            max_retries: 2,
            max_age_seconds: 3600,
        },
    }
}

/// A schedule created at time zero and due at 1000 seconds.
pub fn test_schedule(schedule_name: &str) -> Schedule {
    Schedule {
        tenant: name("acme"),
        name: name(schedule_name),
        request: test_request(seconds(1000)),
        client_token: Some("token".to_owned()),
        id: format!("id{schedule_name}").into(),
        created_at: seconds(0),
        timing_since: seconds(0),
        first_fire_at: seconds(1000),
        run_delay: Duration::ZERO,
        progress: Progress::waiting_until(seconds(1000)),
    }
}

pub fn zone(name: &str) -> Zone {
    name.to_owned().try_into().unwrap()
}
