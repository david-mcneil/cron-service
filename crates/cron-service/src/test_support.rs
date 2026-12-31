//! Example schedules and other values that the unit tests share.

use std::sync::Arc;
use std::time::Duration;

use kv::KvStore;

use crate::clock::TokioClock;
use crate::delivery::{AllowedAddresses, Dependencies, HttpDelivery, Settings, TargetPolicy};
use crate::domain::{
    Name, Progress, Request, RetryPolicy, Schedule, Target, Timestamp, Timing, Window, Zone,
};
use crate::random::Random;
use crate::signing::Signer;
use crate::storage::TargetStorage;
use crate::targets::Targets;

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
        client_token: Some("token".to_owned().try_into().unwrap()),
        id: format!("id{schedule_name}").into(),
        created_at: seconds(0),
        timing_since: seconds(0),
        first_fire_at: seconds(1000),
        run_delay: Duration::ZERO,
        progress: Progress::waiting_until(seconds(1000)),
    }
}

/// Registers targets at any address, from 1000 seconds on. `is_required` says
/// whether events can go only to targets that are registered.
pub fn test_targets(store: Arc<dyn KvStore>, is_required: bool) -> Targets {
    let policy = TargetPolicy::with(AllowedAddresses::Any);
    test_targets_with(policy, store, is_required)
}

pub fn test_targets_with(
    policy: Arc<TargetPolicy>,
    store: Arc<dyn KvStore>,
    is_required: bool,
) -> Targets {
    let clock = Arc::new(TokioClock::starting_at(seconds(1000)));
    let random = Arc::new(Random::from_seed(1));
    let settings = Settings {
        timeout: Duration::from_secs(5),
        max_idle: 0,
    };
    let dependencies = Dependencies {
        policy: policy.clone(),
        signer: Arc::new(Signer::new(Vec::new())),
        clock: clock.clone(),
        random: random.clone(),
    };
    let delivery = HttpDelivery::new(&settings, dependencies).unwrap();
    Targets::new(
        TargetStorage::new(store),
        Arc::new(delivery),
        policy,
        is_required,
        clock,
        random,
    )
}

pub fn zone(name: &str) -> Zone {
    name.to_owned().try_into().unwrap()
}
