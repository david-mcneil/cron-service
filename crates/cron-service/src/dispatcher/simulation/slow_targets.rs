//! Measures what slow targets cost everybody else.
//!
//! The record of the decision on delivery slots,
//! `governance/decisions/delivery-slots.md`, has the numbers that these tests
//! print. To see them:
//!
//! ```text
//! cargo test -p cron-service slow_targets -- --nocapture
//! ```

use super::*;
use crate::domain::RetryPolicy;

/// The servers here have this fraction of the slots, and get this fraction of
/// the load. The times stay the same, because each slot has as many events.
const SCALE: usize = 40;

/// Tenants whose schedules are all due at each full minute, for one server of
/// full size. Three servers share the 240,000 of the load it is built for.
const TENANTS: usize = 80_000;

struct Case {
    /// Of all targets, how many percent never answer.
    hanging: usize,
    /// Of a server of full size.
    slots: usize,
    timeout_seconds: u64,
    /// Whether events fire when the service would let them, and not all at the first
    /// second of the minute, as after an outage.
    is_spread: bool,
    /// The last event for a target that answers starts within this time.
    most_seconds: f64,
}

/// Every tenant has a target of its own and a schedule that runs every minute.
/// Returns how many seconds after their fire time the events for targets that answer
/// started, sorted, over three minutes.
async fn lateness_beside_hanging_targets(case: &Case) -> Vec<f64> {
    let mut world = World::with_target(7, true, Duration::from_millis(400));
    world.delivery_timeout = Duration::from_secs(case.timeout_seconds);
    let service = match case.is_spread {
        true => world.service(),
        false => world.service_without_spread(),
    };
    // Every schedule is created in the minute before its first run.
    sleep_until(&world, seconds(1)).await;
    // Spreads those that hang over the names, which decide whose turn it is.
    let hangs = |index: usize| index * 7919 % 100 < case.hanging;
    let tenants = TENANTS / SCALE;
    join_all((0..tenants).map(async |index| {
        let host = match hangs(index) {
            true => format!("{HANGING}{index}.example"),
            false => format!("good{index}.example"),
        };
        let mut request = test_request(seconds(0));
        request.timing = every("cron(* * * * ? *)", 0);
        request.retry = RetryPolicy::default();
        request.target.url.set_host(Some(&host)).unwrap();
        let schedule = name(if hangs(index) { "bad" } else { "good" });
        let created = service.create(name(&format!("t{index:05}")), schedule, request, None);
        created.await.unwrap();
    }))
    .await;
    let defaults = Settings::default();
    let _server = world.start_server(Settings {
        delivery_slots: case.slots / SCALE,
        delivery_slots_per_host: case.slots / SCALE / 4,
        backlog_limit: defaults.backlog_limit / SCALE,
        ..defaults
    });
    // The first minute shows nothing of the retries of the one before it.
    let (from, until) = (seconds(120), seconds(300));
    sleep_until(&world, until).await;
    let mut first = BTreeMap::new();
    for attempt in world.target.attempts.lock().unwrap().iter() {
        if attempt.schedule == name("good") && (from..until).contains(&attempt.fire_at) {
            let late = attempt.started.since(attempt.fire_at).as_secs_f64();
            first
                .entry((attempt.fire_at, attempt.tenant.clone()))
                .or_insert(late);
        }
    }
    let healthy = (0..tenants).filter(|index| !hangs(*index)).count();
    assert_eq!(first.len(), 3 * healthy, "some runs had no attempt");
    let mut lateness: Vec<_> = first.into_values().collect();
    lateness.sort_by(f64::total_cmp);
    lateness
}

/// Each tenant and each host is far below its own limit here, so only the number
/// of slots and the timeout decide how much the others notice.
#[test]
fn hanging_targets_of_many_tenants_delay_the_others_less_with_more_slots() {
    let case = |hanging, slots, timeout_seconds, most_seconds| Case {
        hanging,
        slots,
        timeout_seconds,
        is_spread: false,
        most_seconds,
    };
    let spread = |hanging, most_seconds| Case {
        hanging,
        slots: 10_000,
        timeout_seconds: 5,
        is_spread: true,
        most_seconds,
    };
    let cases = [
        case(0, 4000, 10, 6.5),
        case(1, 4000, 10, 7.5),
        case(5, 4000, 10, 16.0),
        case(10, 4000, 10, 29.0),
        case(20, 4000, 10, 49.0),
        case(10, 4000, 5, 16.0),
        case(10, 10_000, 10, 8.0),
        case(20, 10_000, 10, 22.0),
        case(10, 10_000, 5, 5.0),
        case(20, 10_000, 5, 8.0),
        case(0, 10_000, 5, 3.0),
        spread(0, 1.0),
        spread(10, 1.0),
        spread(20, 1.0),
    ];
    std::thread::scope(|scope| {
        for case in &cases {
            scope.spawn(|| {
                let late = block_on(lateness_beside_hanging_targets(case));
                let last = late[late.len() - 1];
                println!(
                    "{}% hang, {} slots, timeout {} s, spread {}: half {:.1} s, 99% {:.1} s, last {last:.1} s",
                    case.hanging,
                    case.slots,
                    case.timeout_seconds,
                    case.is_spread,
                    late[late.len() / 2],
                    late[late.len() * 99 / 100],
                );
                assert!(last < case.most_seconds, "{last}");
            });
        }
    });
}

/// What became of many events of one tenant that were due at the same moment.
struct Burst {
    /// How many seconds late each event that had an attempt started, sorted.
    lateness: Vec<f64>,
    /// Events that failed, and had no attempt.
    never_sent: usize,
    /// Runs without an attempt of a schedule for the same host that runs every
    /// minute, and of one for another host.
    missed_runs: [usize; 2],
}

const BURST: usize = 8000;

/// Three servers with the default settings, except for the slots of a target.
/// The target takes `answer` for each event.
async fn burst(answer: Duration, slots_per_target: usize, age: u32, minutes: usize) -> Burst {
    let world = World::new(7, true);
    let tenant = name("acme");
    let answers = HashMap::from([(tenant.clone(), answer)]);
    *world.target.answer_times.lock().unwrap() = answers;
    let service = world.service_without_spread();
    let start = seconds(600);
    let create = async |schedule: &str, host: &str, timing: Timing| {
        let mut request = test_request(start);
        request.timing = timing;
        request.retry.max_age_seconds = age;
        request.target.url.set_host(Some(host)).unwrap();
        let created = service.create(tenant.clone(), name(schedule), request, None);
        created.await.unwrap();
    };
    join_all((0..BURST).map(async |index| {
        create(&format!("burst-{index}"), "api.example", at_once(600)).await;
    }))
    .await;
    let every_minute = || every("cron(* * * * ? *)", 0);
    create("same-host", "api.example", every_minute()).await;
    create("other-host", "other.example", every_minute()).await;
    let _servers = [(); SERVERS].map(|()| {
        world.start_server(Settings {
            delivery_slots_per_target: slots_per_target,
            ..Settings::default()
        })
    });
    sleep_until(&world, start.plus(Duration::from_secs(60) * minutes as u32)).await;

    let attempts = world.target.attempts.lock().unwrap().clone();
    let first_attempts = |schedule: &str| {
        let mut first = BTreeMap::new();
        for attempt in &attempts {
            if attempt.schedule.as_str().starts_with(schedule) && attempt.fire_at >= start {
                let late = attempt.started.since(attempt.fire_at).as_secs_f64();
                first
                    .entry((attempt.schedule.clone(), attempt.fire_at))
                    .or_insert(late);
            }
        }
        let mut lateness: Vec<_> = first.into_values().collect();
        lateness.sort_by(f64::total_cmp);
        lateness
    };
    let mut never_sent = 0;
    for index in 0..BURST {
        let schedule = name(&format!("burst-{index}"));
        let progress = service.get(&tenant, &schedule).await.unwrap().progress;
        if matches!(progress.state, State::Failed { .. }) && progress.attempts == 0 {
            never_sent += 1;
        }
    }
    let missed_runs = ["same-host", "other-host"].map(|schedule| {
        let lateness = first_attempts(schedule);
        minutes - lateness.len()
    });
    let result = Burst {
        lateness: first_attempts("burst-"),
        never_sent,
        missed_runs,
    };
    println!(
        "{BURST} events, answers after {answer:?}, {slots_per_target} slots, age {age} s: \
         last after {:.0} s, {} never sent, runs missed: {} for the same host, {} for another",
        result.lateness.last().unwrap(),
        result.never_sent,
        result.missed_runs[0],
        result.missed_runs[1],
    );
    result
}

/// Its target gets 10 events at once from each server, however many slots are
/// free.
#[test]
fn a_burst_for_one_target_holds_up_that_target_and_no_other() {
    let check = |answer_ms, slots, minutes, most_seconds, most_missed| {
        let answer = Duration::from_millis(answer_ms);
        let burst = block_on(burst(answer, slots, 3600, minutes));
        assert_eq!((burst.lateness.len(), burst.never_sent), (BURST, 0));
        let last = burst.lateness[BURST - 1];
        assert!(last < most_seconds, "{last}");
        let [same_host, other_host] = burst.missed_runs;
        assert!(same_host <= most_missed, "{same_host} runs missed");
        assert_eq!(other_host, 0);
    };
    std::thread::scope(|scope| {
        scope.spawn(|| check(200, 10, 3, 80.0, 1));
        scope.spawn(|| check(1000, 10, 6, 310.0, 5));
        scope.spawn(|| check(1000, 50, 3, 65.0, 0));
    });
}

/// The target is healthy. The events fail because they have to wait for longer
/// than their caller allows.
#[test]
fn events_that_wait_for_longer_than_their_age_fail_without_an_attempt() {
    let burst = block_on(burst(Duration::from_secs(1), 10, 60, 6));
    assert!(burst.never_sent > BURST / 2, "{}", burst.never_sent);
    assert_eq!(burst.lateness.len() + burst.never_sent, BURST);
    assert!(*burst.lateness.last().unwrap() < 62.0);
}
