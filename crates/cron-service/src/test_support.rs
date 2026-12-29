//! Values shared by the unit tests.

use std::time::Duration;

use crate::domain::{Name, Request, RetryPolicy, Schedule, State, Target, Timestamp, Window};

pub fn seconds(seconds: i64) -> Timestamp {
    Timestamp::from_millis(seconds * 1000)
}

pub fn name(text: &str) -> Name {
    text.try_into().unwrap()
}

/// A request for delivery within a minute of `start`.
pub fn test_request(start: Timestamp) -> Request {
    Request {
        window: Window::new(start, Duration::from_secs(60)).unwrap(),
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
        event_id: format!("event-{schedule_name}"),
        created_at: seconds(0),
        fire_at: seconds(1000),
        attempts: 0,
        last_error: None,
        state: State::Scheduled {
            due_at: seconds(1000),
        },
    }
}
