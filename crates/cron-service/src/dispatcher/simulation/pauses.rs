//! Checks that an endpoint that is down gets few requests, and that nobody pays for that:
//! not the events that wait for it, and not the endpoints that work.

use super::*;
use crate::domain::RetryPolicy;

const HOUR: i64 = 3600;

/// The path where schedules send their events, unless a test says otherwise.
const PATH: &str = "/hook";

async fn create(world: &World, schedule: &str, expression: &str, path: &str) {
    let mut request = test_request(seconds(0));
    request.timing = every(expression, 0);
    request.target.url.set_path(path);
    // What a caller gets who has chosen nothing about retries.
    request.retry = RetryPolicy::default();
    let service = world.service_without_spread();
    let created = service.create(name("acme"), name(schedule), request, None);
    created.await.unwrap();
}

/// A world just before an hour begins, with 100 schedules that run at its start. Their
/// endpoint answers nobody.
async fn world_with_an_outage() -> World {
    let world = World::with_target(1, true, Duration::from_millis(200));
    sleep_until(&world, seconds(HOUR - 120)).await;
    set_hanging(&world, PATH, true);
    for index in 0..100 {
        create(
            &world,
            &format!("hourly-{index}"),
            "cron(0 * * * ? *)",
            PATH,
        )
        .await;
    }
    world
}

fn set_hanging(world: &World, path: &str, hangs: bool) {
    let mut paths = world.target.hanging_paths.lock().unwrap();
    match hangs {
        true => paths.insert(path.to_owned()),
        false => paths.remove(path),
    };
}

fn start_servers(world: &World) -> [(JoinHandle<()>, CancellationToken); SERVERS] {
    [(); SERVERS].map(|()| world.start_server(Settings::default()))
}

fn attempts(world: &World) -> Vec<Attempt> {
    world.target.attempts.lock().unwrap().clone()
}

/// Checks that a schedule that runs every minute had all its runs, at once and on time.
fn assert_on_time(world: &World, schedule: &str, runs: std::ops::Range<i64>) {
    let of_schedule = attempts(world)
        .into_iter()
        .filter(|a| a.schedule == name(schedule));
    let found: Vec<_> = of_schedule.collect();
    let fire_times: Vec<_> = found.iter().map(|attempt| attempt.fire_at).collect();
    let expected: Vec<_> = runs.map(|minute| seconds(minute * 60)).collect();
    assert_eq!(fire_times, expected);
    for attempt in found {
        let late = attempt.started.since(attempt.fire_at);
        assert!(late <= Duration::from_secs(1), "{attempt:?}");
    }
}

/// Without pauses, each event would be sent eleven times, which makes 1,100 requests.
#[tokio::test(start_paused = true)]
async fn an_endpoint_that_is_down_gets_few_requests() {
    let world = world_with_an_outage().await;
    let _servers = start_servers(&world);
    sleep_until(&world, seconds(2 * HOUR - 10)).await;
    let attempts = attempts(&world);
    let until = |time: Timestamp| attempts.iter().filter(|a| a.started < time).count();
    let (first, all) = (until(seconds(HOUR + 120)), attempts.len());
    println!("{all} requests in an hour, {first} in the first two minutes");
    assert!(first <= 50, "{first}");
    assert!(all <= 260, "{all}");

    // The events have become too old, and their schedules go on.
    sleep_until(&world, seconds(2 * HOUR + 120)).await;
    for index in 0..100 {
        let schedule = name(&format!("hourly-{index}"));
        let stored = world.service().get(&name("acme"), &schedule).await.unwrap();
        let failure = stored.latest_failure().unwrap();
        let error = failure.error.as_deref().unwrap();
        let reasons = [
            "the event expired while its target did not accept events",
            // These were the first, and have used up their attempts.
            "the target did not answer in time",
        ];
        assert!(reasons.contains(&error), "{error}");
        assert_eq!(failure.time, seconds(HOUR), "{failure:?}");
    }
}

/// Otherwise every target that is down would look like a server that is behind. That is
/// what wakes an operator, who can do nothing about this.
#[tokio::test(start_paused = true)]
async fn events_for_a_paused_endpoint_do_not_count_as_late() {
    let world = world_with_an_outage().await;
    create(&world, "every-minute", "cron(* * * * ? *)", PATH).await;
    let _servers = start_servers(&world);
    sleep_until(&world, seconds(HOUR + 30)).await;
    for minute in 1..50 {
        sleep_until(&world, seconds(HOUR + 60 * minute + 30)).await;
        assert_eq!(world.metrics.paused_endpoints.get(), 1);
        // A server only learns from its own attempts, and its next poll comes after them.
        let shown = oldest_due(&world);
        assert!(shown <= 10.0, "{shown} s in minute {minute}");
    }
    sleep_until(&world, seconds(HOUR + 50 * 60)).await;
    set_hanging(&world, PATH, false);
    sleep_until(&world, seconds(HOUR + 52 * 60)).await;
    assert_eq!(world.metrics.paused_endpoints.get(), 0);

    let text = world.metrics.render().unwrap();
    let value = |line: &str| -> f64 {
        let line = text.lines().find(|found| found.starts_with(line)).unwrap();
        line.rsplit(' ').next().unwrap().parse().unwrap()
    };
    let (late, all) = (
        value(r#"cron_lateness_seconds_bucket{le="30"}"#),
        value("cron_lateness_seconds_count"),
    );
    assert_eq!(late, all);
    assert!(value(r#"cron_runs_left_out_total{reason="paused"}"#) > 10.0);
}

#[tokio::test(start_paused = true)]
async fn events_outlast_an_outage_of_their_endpoint() {
    let world = world_with_an_outage().await;
    let _servers = start_servers(&world);
    let works_again = seconds(HOUR + 40 * 60);
    sleep_until(&world, works_again).await;
    set_hanging(&world, PATH, false);
    sleep_until(&world, seconds(2 * HOUR - 10)).await;
    let accepted: Vec<_> = attempts(&world)
        .into_iter()
        .filter(|attempt| attempt.result == Some(Ok(())))
        .collect();
    let schedules: HashSet<_> = accepted.iter().map(|a| a.schedule.clone()).collect();
    assert_eq!((accepted.len(), schedules.len()), (100, 100));
    let last = accepted.iter().map(|a| a.started).max().unwrap();
    println!(
        "the last one {:?} after the outage",
        last.since(works_again)
    );
    assert!(last <= works_again.plus(Duration::from_secs(75)), "{last}");
}

/// Two programs can share a host, and one of them can be down.
#[tokio::test(start_paused = true)]
async fn an_endpoint_that_is_down_delays_no_others_at_its_host() {
    let world = world_with_an_outage().await;
    create(&world, "other", "cron(* * * * ? *)", "/other").await;
    let _servers = start_servers(&world);
    // Right at the start of the hour, requests that hang have all slots of the host.
    sleep_until(&world, seconds(HOUR + 30)).await;
    world.target.attempts.lock().unwrap().clear();
    sleep_until(&world, seconds(2 * HOUR - 30)).await;
    assert_on_time(&world, "other", 61..120);
}

/// The endpoint works, and cannot handle some events. The others must not wait for them.
#[tokio::test(start_paused = true)]
async fn a_few_bad_events_delay_no_others() {
    let world = World::with_target(1, true, Duration::from_millis(200));
    for schedule in ["bad-1", "bad-2", "bad-3", "good"] {
        create(&world, schedule, "cron(* * * * ? *)", PATH).await;
        if schedule != "good" {
            let mut bad_events = world.target.bad_events.lock().unwrap();
            bad_events.insert(name(schedule));
        }
    }
    let _servers = start_servers(&world);
    sleep_until(&world, seconds(30 * 60 + 30)).await;
    assert_on_time(&world, "good", 1..31);
}
