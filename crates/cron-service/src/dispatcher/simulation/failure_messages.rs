//! Checks that tenants are told of their failures, once and not too often, whatever
//! happens in between.

use serde_json::{Value, json};

use super::*;
use crate::domain::MessageSetting;
use crate::storage::StorageError;

/// A failure message, and when it was sent.
#[derive(Debug, Clone)]
pub struct SentMessage {
    pub tenant: Name,
    pub sent: Timestamp,
    pub body: Value,
    pub is_accepted: bool,
}

impl SentMessage {
    /// The schedules that it names.
    pub fn names(&self) -> Vec<Name> {
        let failures = self.body["Failures"].as_array().unwrap();
        let names = failures.iter().map(|failure| failure["Name"].as_str());
        names.map(|name_| name(name_.unwrap())).collect()
    }
}

/// Has the messages of a tenant sent to a URL at `host`.
pub async fn ask_for_messages(world: &World, tenant: &str, host: &str) {
    let settings = world.message_settings();
    let url: url::Url = format!("https://{host}/failures").parse().unwrap();
    loop {
        let setting = MessageSetting::new(url.clone(), world.clock.now());
        match settings.put(&name(tenant), setting, None, 7).await {
            // The answer to an earlier try was lost.
            Ok(_) | Err(StorageError::Conflict) => return,
            Err(_) => world.sleep_up_to(Duration::from_secs(1)).await,
        }
    }
}

/// When the next check of a tenant is.
pub async fn next_check(world: &World, tenant: &str) -> Option<Timestamp> {
    loop {
        if let Ok(stored) = world.message_settings().get(&name(tenant)).await {
            return stored.unwrap().setting.progress.due_at;
        }
    }
}

fn messages(world: &World) -> Vec<SentMessage> {
    world.target.messages.lock().unwrap().clone()
}

/// A world in which everything works, and no target accepts an event.
async fn world_with_failures(tenant: &str) -> World {
    let world = World::with_target(1, true, Duration::ZERO);
    world.target.refuses_events.store(true, Relaxed);
    ask_for_messages(&world, tenant, "shop.example").await;
    world
}

#[tokio::test(start_paused = true)]
async fn ten_thousand_failures_make_one_message() {
    let world = world_with_failures("acme").await;
    create_many(&world, "acme", 10_000, 1000).await;
    let _server = world.start_server(large_server());
    sleep_until(&world, seconds(3600)).await;

    let attempts = world.target.attempts.lock().unwrap().clone();
    let last = attempts.iter().map(|attempt| attempt.started).max();
    assert_eq!(attempts.len(), 10_000);
    let messages = messages(&world);
    assert_eq!(messages.len(), 1, "{messages:?}");
    let message = &messages[0];
    assert!(last.unwrap() < message.sent && message.sent <= seconds(1200));
    assert_eq!(message.names().len(), 20);
    assert_eq!(message.body["HasMore"], json!(true));
    // The failures themselves cost next to nothing.
    let counts = &world.store.counts;
    let (reads, writes) = (
        counts.setting_reads.load(Relaxed),
        counts.setting_writes.load(Relaxed),
    );
    assert!(
        reads <= 10 && writes <= 10,
        "{reads} reads and {writes} writes"
    );
}

/// For simulations of hours, in which nothing has to happen to the second.
fn rare_polls() -> Settings {
    Settings {
        poll_interval: Duration::from_secs(20),
        ..settings()
    }
}

#[tokio::test(start_paused = true)]
async fn a_tenant_is_told_everything_once_its_url_works_again() {
    let world = world_with_failures("acme").await;
    world.target.refuses_messages.store(true, Relaxed);
    let service = world.service_without_spread();
    for (schedule, start) in [("first", 1000), ("second", 5000)] {
        let mut request = test_request(seconds(start));
        request.timing = at_once(start);
        let created = service.create(name("acme"), name(schedule), request, None);
        created.await.unwrap();
    }
    let _server = world.start_server(rare_polls());
    sleep_until(&world, seconds(3 * 60 * 60)).await;
    let refused = messages(&world);
    assert!((6..=9).contains(&refused.len()), "{} tries", refused.len());

    world.target.refuses_messages.store(false, Relaxed);
    sleep_until(&world, seconds(5 * 60 * 60)).await;
    let accepted = messages(&world).split_off(refused.len());
    assert_eq!(accepted.len(), 1, "{accepted:?}");
    assert_eq!(accepted[0].names(), [name("second"), name("first")]);
    assert_eq!(next_check(&world, "acme").await, None);
}

#[tokio::test(start_paused = true)]
async fn a_tenant_is_told_what_an_outage_prevented() {
    let world = World::new(5, true);
    ask_for_messages(&world, "acme", "shop.example").await;
    let service = world.service_without_spread();
    for (schedule, timing, max_age_seconds) in [
        ("minutely", every("cron(* * * * ? *)", 0), 60),
        ("lost", at_once(60), 60),
        ("late", at_once(60), 3600),
    ] {
        let mut request = test_request(seconds(60));
        request.timing = timing;
        request.retry.max_age_seconds = max_age_seconds;
        let created = service.create(name("acme"), name(schedule), request, None);
        created.await.unwrap();
    }
    sleep_until(&world, seconds(630)).await;
    let _server = world.start_server(settings());
    sleep_until(&world, seconds(3600)).await;
    let messages = messages(&world);
    assert_eq!(messages.len(), 1, "{messages:?}");
    let mut failures = messages[0].body["Failures"].as_array().unwrap().clone();
    failures.sort_by_key(|failure| failure["Name"].as_str().unwrap().to_owned());
    let lost = json!({
        "Name": "lost",
        "Reason": "MISSED",
        "ScheduleTime": "1970-01-01T00:01:00.000Z",
        "Attempts": 0,
        "LastError": failures[0]["LastError"],
    });
    let minutely = json!({
        "Name": "minutely",
        "Reason": "MISSED",
        "ScheduleTime": "1970-01-01T00:09:00.000Z",
        "Attempts": 0,
        "LastError": failures[1]["LastError"],
        "MissedRuns": 9,
    });
    assert_eq!(failures, [lost, minutely]);
    assert_eq!(messages[0].body["HasMore"], json!(false));
}

#[tokio::test(start_paused = true)]
async fn another_url_is_not_blamed_for_what_the_old_one_refused() {
    let world = world_with_failures("acme").await;
    create_many(&world, "acme", 1, 100).await;
    let _server = world.start_server(settings());
    // The old URL hangs while the tenant chooses another.
    let answer_times = || world.target.answer_times.lock().unwrap();
    answer_times().insert(name("acme"), Duration::from_secs(5));
    world.target.refuses_messages.store(true, Relaxed);
    while messages(&world).is_empty() {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let (settings, acme) = (world.message_settings(), name("acme"));
    let stored = settings.get(&acme).await.unwrap().unwrap();
    let other = "https://other.example/".parse().unwrap();
    let changed = stored.setting.with_url(other, world.clock.now());
    let put = settings.put(&acme, changed.clone(), Some(&stored), 7);
    put.await.unwrap();
    tokio::time::sleep(Duration::from_secs(20)).await;
    let stored = settings.get(&acme).await.unwrap().unwrap();
    assert_eq!(stored.setting, changed);

    world.target.refuses_messages.store(false, Relaxed);
    tokio::time::sleep(Duration::from_secs(300)).await;
    let messages = messages(&world);
    assert_eq!(messages.len(), 2, "{messages:?}");
    assert_eq!(messages[1].names(), [name("acme-0")]);
}

/// Nobody wants a message for every run.
#[tokio::test(start_paused = true)]
async fn a_schedule_that_goes_on_failing_is_named_once_until_it_recovers() {
    let world = world_with_failures("acme").await;
    let mut request = test_request(seconds(0));
    request.timing = every("cron(* * * * ? *)", 0);
    let service = world.service();
    let created = service.create(name("acme"), name("minutely"), request, None);
    created.await.unwrap();
    let _server = world.start_server(rare_polls());
    for (refuses, until_minute, expected) in [(true, 40, 1), (false, 60, 1), (true, 70, 2)] {
        world.target.refuses_events.store(refuses, Relaxed);
        sleep_until(&world, seconds(until_minute * 60)).await;
        let messages = messages(&world);
        assert_eq!(messages.len(), expected, "{until_minute}: {messages:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_url_for_messages_that_hangs_delays_no_events() {
    let world = World::with_target(1, true, Duration::ZERO);
    world.target.refuses_events.store(true, Relaxed);
    ask_for_messages(&world, "acme", HANGING).await;
    create_many(&world, "acme", 1, 100).await;
    let mut request = test_request(seconds(100));
    request.timing = every("cron(* * * * ? *)", 0);
    let service = world.service();
    for index in 0..4 {
        let schedule = name(&format!("minutely-{index}"));
        let created = service.create(name("acme"), schedule, request.clone(), None);
        created.await.unwrap();
    }
    let _server = world.start_server(settings());
    sleep_until(&world, seconds(30 * 60)).await;
    assert!(
        messages(&world)
            .iter()
            .filter(|message| !message.is_accepted)
            .count()
            >= 3
    );
    for attempt in world.target.attempts.lock().unwrap().iter() {
        let late = attempt.started.since(attempt.fire_at);
        assert!(late <= Duration::from_secs(1), "{attempt:?}");
    }
}
