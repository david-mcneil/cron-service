//! Runs whole workers against a store and a target that misbehave, and checks
//! that every promise still holds.
//!
//! Time is simulated and every random choice comes from one seed, so a run
//! takes a fraction of a second and a failing seed fails the same way each
//! time. To replay one:
//!
//! ```text
//! SIMULATION_SEED=17 cargo test -p cron-service simulation
//! ```

use std::sync::Mutex;
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use kv::{
    Attributes, Condition, IndexEntry, IndexQuery, Key, KvError, KvStore, MemoryStore, Page,
    PartitionQuery, StoredItem, Version,
};
use tokio::task::JoinHandle;

use super::*;
use crate::clock::TokioClock;
use crate::delivery::DeliveryError;
use crate::domain::{Name, Schedule, State, Timestamp};
use crate::repository::table_schema;
use crate::service::{ScheduleService, ServiceError};
use crate::test_support::{name, seconds, test_request};

const SEEDS: u64 = 40;
const SCHEDULES: usize = 40;
const WORKERS: usize = 3;

fn settings() -> Settings {
    Settings {
        poll_interval: Duration::from_secs(1),
        poll_limit: 10,
        max_in_flight: 8,
        max_in_flight_per_tenant: 5,
        delivery_timeout: Duration::from_secs(10),
        claim_length: Duration::from_secs(30),
        max_shards: 8,
        lease_length: Duration::from_secs(15),
        drain_timeout: Duration::from_secs(5),
    }
}

/// A store whose calls are slow, fail, or succeed without saying so. Some take
/// longer than a claim lasts, as if the worker's machine had been suspended.
struct FaultyStore {
    inner: MemoryStore,
    random: Arc<Random>,
    fault_rate: f64,
    /// The answers to this many of the next writes are lost.
    answers_to_lose: Mutex<u32>,
}

impl FaultyStore {
    async fn call<T>(
        &self,
        operation: impl Future<Output = Result<T, KvError>>,
    ) -> Result<T, KvError> {
        self.delay().await;
        if self.random.fraction() < self.fault_rate {
            return Err(KvError::Unavailable("request lost".to_owned()));
        }
        let result = operation.await;
        self.delay().await;
        if self.random.fraction() < self.fault_rate {
            return Err(KvError::Unavailable("answer lost".to_owned()));
        }
        result
    }

    async fn delay(&self) {
        let is_paused = self.random.fraction() < self.fault_rate / 8.0;
        let longest_ms = if is_paused { 40_000.0 } else { 25.0 };
        let delay = Duration::from_millis((self.random.fraction() * longest_ms) as u64);
        tokio::time::sleep(delay).await;
    }
}

#[async_trait]
impl KvStore for FaultyStore {
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        self.call(self.inner.get(key)).await
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        self.call(self.inner.query(query)).await
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<Vec<IndexEntry>, KvError> {
        self.call(self.inner.query_index(query)).await
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        let version = self
            .call(self.inner.put(key, attributes, condition))
            .await?;
        // Shard leases are written as well, and are not what the tests are
        // about.
        let mut answers_to_lose = self.answers_to_lose.lock().unwrap();
        if *answers_to_lose > 0 && key.partition.starts_with("schedule#") {
            *answers_to_lose -= 1;
            return Err(KvError::Unavailable("answer lost".to_owned()));
        }
        Ok(version)
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        self.call(self.inner.delete(key, version)).await
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Attempt {
    schedule: Name,
    started: Timestamp,
    /// When the claim that the attempt was made under runs out.
    claimed_until: Timestamp,
    /// `None` if the worker stopped before the attempt ended.
    ended: Option<Timestamp>,
    result: Option<Result<(), DeliveryError>>,
}

/// A target that records every call, and is healthy or not at random.
struct RecordingTarget {
    attempts: Mutex<Vec<Attempt>>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
    healthy: bool,
    /// The longest time an answer takes.
    longest_answer: Duration,
}

#[async_trait]
impl Deliver for RecordingTarget {
    async fn deliver(&self, schedule: &Schedule) -> Result<(), DeliveryError> {
        let State::Delivering { claimed_until, .. } = schedule.state else {
            panic!("delivered without a claim: {schedule:?}");
        };
        let index = {
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push(Attempt {
                schedule: schedule.name.clone(),
                started: self.clock.now(),
                claimed_until,
                ended: None,
                result: None,
            });
            attempts.len() - 1
        };
        let choice = if self.healthy {
            0.0
        } else {
            self.random.fraction()
        };
        let delay = self.longest_answer.mul_f64(self.random.fraction());
        tokio::time::sleep(delay).await;
        let result = match choice {
            c if c < 0.60 => Ok(()),
            c if c < 0.85 => Err(DeliveryError::Temporary("status 503".to_owned())),
            c if c < 0.90 => Err(DeliveryError::Permanent("status 400".to_owned())),
            // Never answers, so the worker has to give up.
            _ => std::future::pending().await,
        };
        let mut attempts = self.attempts.lock().unwrap();
        attempts[index].ended = Some(self.clock.now());
        attempts[index].result = Some(result.clone());
        result
    }
}

struct World {
    clock: Arc<TokioClock>,
    random: Arc<Random>,
    store: Arc<FaultyStore>,
    target: Arc<RecordingTarget>,
}

impl World {
    fn new(seed: u64, healthy: bool) -> Self {
        Self::with_target(seed, healthy, Duration::from_secs(2))
    }

    fn with_target(seed: u64, healthy: bool, longest_answer: Duration) -> Self {
        let clock = Arc::new(TokioClock::starting_at(seconds(0)));
        let random = Arc::new(Random::from_seed(seed));
        let store_clock = clock.clone();
        let inner = MemoryStore::new(table_schema("simulation"))
            .with_clock(move || {
                UNIX_EPOCH + Duration::from_millis(store_clock.now().as_millis() as u64)
            })
            // Longer than a poll interval, so that workers see schedules
            // that they have just claimed or finished.
            .with_index_lag(Duration::from_secs(3));
        Self {
            store: Arc::new(FaultyStore {
                inner,
                random: random.clone(),
                fault_rate: if healthy { 0.0 } else { 0.03 },
                answers_to_lose: Mutex::new(0),
            }),
            target: Arc::new(RecordingTarget {
                attempts: Mutex::default(),
                clock: clock.clone(),
                random: random.clone(),
                healthy,
                longest_answer,
            }),
            clock,
            random,
        }
    }

    fn repository(&self) -> Arc<ScheduleRepository> {
        let retention = Duration::from_secs(7 * 24 * 60 * 60);
        Arc::new(ScheduleRepository::new(self.store.clone(), retention))
    }

    fn service(&self) -> ScheduleService {
        ScheduleService::new(self.repository(), self.clock.clone(), self.random.clone())
    }

    fn start_worker(&self, settings: Settings) -> (JoinHandle<()>, CancellationToken) {
        let dispatcher = Dispatcher::new(
            settings,
            Dependencies {
                schedules: self.repository(),
                leases: LeaseRepository::new(self.store.clone()),
                target: self.target.clone(),
                clock: self.clock.clone(),
                random: self.random.clone(),
                metrics: Metrics::new().unwrap(),
            },
        );
        let stop = CancellationToken::new();
        (tokio::spawn(dispatcher.run(stop.clone())), stop)
    }

    /// Runs a worker that keeps crashing, or stopping in an orderly way, and
    /// coming back.
    async fn run_unreliable_worker(&self) {
        loop {
            let (worker, stop) = self.start_worker(settings());
            self.sleep_up_to(Duration::from_secs(120)).await;
            if self.random.fraction() < 0.5 {
                worker.abort();
            } else {
                stop.cancel();
            }
            let _ = worker.await;
            self.sleep_up_to(Duration::from_secs(20)).await;
        }
    }

    async fn sleep_up_to(&self, longest: Duration) {
        tokio::time::sleep(longest.mul_f64(self.random.fraction())).await;
    }
}

/// Repeats an operation for as long as its outcome is unknown, as a caller of
/// the API would.
async fn until_answered<T, F>(mut operation: impl FnMut() -> F) -> Result<T, ServiceError>
where
    F: Future<Output = Result<T, ServiceError>>,
{
    loop {
        match operation().await {
            Err(ServiceError::Unavailable(_)) => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            answer => return answer,
        }
    }
}

struct Outcome {
    schedules: Vec<Schedule>,
    attempts: Vec<Attempt>,
}

/// Creates schedules, cancels some of them, and runs unreliable workers until
/// every schedule has finished.
async fn simulate(seed: u64) -> Outcome {
    let world = World::new(seed, false);
    let service = world.service();
    let tenant = |index: usize| name(["acme", "globex"][index % 2]);
    let schedule_name = |index: usize| name(&format!("s{index}"));

    let client = async {
        for index in 0..SCHEDULES {
            let start = seconds((world.random.fraction() * 600.0) as i64);
            until_answered(|| {
                let token = Some(format!("token-{index}"));
                service.create(
                    tenant(index),
                    schedule_name(index),
                    test_request(start),
                    token,
                )
            })
            .await
            .unwrap();
        }
        // Cancel around the time of delivery, when it is hardest to get right.
        join_all((0..SCHEDULES).step_by(4).map(async |index| {
            let (tenant, name) = (tenant(index), schedule_name(index));
            let schedule = until_answered(|| service.get(&tenant, &name))
                .await
                .unwrap();
            tokio::time::sleep(schedule.fire_at.since(world.clock.now())).await;
            world.sleep_up_to(Duration::from_secs(8)).await;
            // A refusal is fine: the delivery may have started or finished.
            let _ = until_answered(|| service.cancel(&tenant, &name)).await;
        }))
        .await;
        loop {
            let mut schedules = Vec::new();
            for index in 0..SCHEDULES {
                let (tenant, name) = (tenant(index), schedule_name(index));
                schedules.push(
                    until_answered(|| service.get(&tenant, &name))
                        .await
                        .unwrap(),
                );
            }
            if schedules.iter().all(|s| s.finished_at().is_some()) {
                return schedules;
            }
            tokio::time::sleep(Duration::from_secs(30)).await;
            assert!(
                world.clock.now() < seconds(4 * 60 * 60),
                "some schedules never finish: {schedules:#?}"
            );
        }
    };
    let workers = join_all((0..WORKERS).map(|_| world.run_unreliable_worker()));
    let schedules = tokio::select! {
        biased;
        schedules = client => schedules,
        _ = workers => unreachable!("workers run forever"),
    };
    let attempts = world.target.attempts.lock().unwrap().clone();
    Outcome {
        schedules,
        attempts,
    }
}

fn check(outcome: &Outcome) {
    for schedule in &outcome.schedules {
        let attempts: Vec<_> = outcome
            .attempts
            .iter()
            .filter(|attempt| attempt.schedule == schedule.name)
            .collect();
        let context = format!("{schedule:#?}\n{attempts:#?}");
        let request = &schedule.request;

        let latest = schedule.fire_at.plus(request.retry.max_age());
        for attempt in &attempts {
            assert!(
                attempt.started >= request.window.start(),
                "early: {context}"
            );
            assert!(attempt.started <= latest, "too late: {context}");
            assert!(
                attempt.started.plus(settings().delivery_timeout) <= attempt.claimed_until,
                "could outlast its claim: {context}"
            );
        }
        assert!(
            attempts.len() <= schedule.attempts as usize
                && schedule.attempts <= request.retry.max_attempts(),
            "too many attempts: {context}"
        );
        for pair in attempts.windows(2) {
            if let Some(ended) = pair[0].ended {
                assert!(ended <= pair[1].started, "overlapping: {context}");
            }
        }

        let accepted = attempts.iter().any(|a| a.result == Some(Ok(())));
        let refused = attempts
            .iter()
            .any(|a| matches!(a.result, Some(Err(DeliveryError::Permanent(_)))));
        match schedule.state {
            State::Delivered { .. } => assert!(accepted, "not delivered: {context}"),
            State::Failed { .. } => assert!(
                refused || schedule.attempts == request.retry.max_attempts(),
                "gave up early: {context}"
            ),
            State::Cancelled { at } => assert!(
                attempts
                    .iter()
                    .all(|attempt| attempt.ended.unwrap_or(attempt.started) <= at),
                "attempted during or after cancellation: {context}"
            ),
            State::Scheduled { .. } | State::Delivering { .. } => {
                panic!("not finished: {context}")
            }
        }
    }
}

#[test]
fn every_promise_holds_despite_faults() {
    let seeds = match std::env::var("SIMULATION_SEED") {
        Ok(seed) => {
            let seed = seed.parse().unwrap();
            seed..seed + 1
        }
        Err(_) => 0..SEEDS,
    };
    // Each seed gets a runtime of its own, so seeds can run side by side.
    let failed: Vec<u64> = std::thread::scope(|scope| {
        let runs: Vec<_> = seeds
            .map(|seed| (seed, scope.spawn(move || check(&run(seed)))))
            .collect();
        runs.into_iter()
            .filter_map(|(seed, run)| run.join().is_err().then_some(seed))
            .collect()
    });
    assert!(failed.is_empty(), "failing seeds: {failed:?}");
}

#[test]
fn a_seed_always_gives_the_same_run() {
    let (first, second) = (run(3), run(3));
    assert_eq!(first.attempts, second.attempts);
    assert_eq!(first.schedules, second.schedules);
}

fn run(seed: u64) -> Outcome {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(simulate(seed))
}

/// The promise behind the margin that `Window` keeps free at its end.
#[tokio::test(start_paused = true)]
async fn events_stay_in_their_window_when_a_worker_crashes() {
    let world = World::new(1, true);
    let service = world.service();
    let start = seconds(100);
    for index in 0..30 {
        let request = test_request(start);
        service
            .create(name("acme"), name(&format!("s{index}")), request, None)
            .await
            .unwrap();
    }
    let everything = Settings {
        max_shards: 16,
        max_in_flight: 100,
        max_in_flight_per_tenant: 100,
        ..settings()
    };
    let (crashing, _) = world.start_worker(everything.clone());
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (_spare, _) = world.start_worker(everything);

    let until_crash = seconds(115).since(world.clock.now());
    tokio::time::sleep(until_crash).await;
    let before = world.target.attempts.lock().unwrap().len();
    crashing.abort();
    tokio::time::sleep(Duration::from_secs(120)).await;

    let window = test_request(start).window;
    let end = start.plus(window.length());
    let attempts = world.target.attempts.lock().unwrap().clone();
    assert!(
        before > 0 && before < 30,
        "the crash came too early or late"
    );
    for index in 0..30 {
        let schedule = name(&format!("s{index}"));
        let first = attempts.iter().find(|a| a.schedule == schedule).unwrap();
        assert!((start..=end).contains(&first.started), "{first:?}");
    }
}

/// One tenant's slow target must not hold up another tenant's events.
#[tokio::test(start_paused = true)]
async fn a_tenant_with_a_backlog_does_not_block_others() {
    let world = World::new(2, true);
    let service = world.service();
    for index in 0..100 {
        let slow = name(&format!("slow{index}"));
        let request = test_request(seconds(0));
        service
            .create(name("noisy"), slow, request, None)
            .await
            .unwrap();
    }
    let quick = name("quick");
    let request = test_request(seconds(60));
    service
        .create(name("quiet"), quick.clone(), request, None)
        .await
        .unwrap();

    let one_at_a_time = Settings {
        max_shards: 16,
        // Fewer than the backlog of each shard, so that the quiet tenant's
        // event is only found once the backlog has been moved out of the way.
        poll_limit: 2,
        max_in_flight: 20,
        max_in_flight_per_tenant: 1,
        ..settings()
    };
    let (_worker, _) = world.start_worker(one_at_a_time);
    tokio::time::sleep(Duration::from_secs(60 + 60)).await;
    let attempts = world.target.attempts.lock().unwrap().clone();
    assert!(attempts.iter().any(|attempt| attempt.schedule == quick));
}

/// The claim was stored, so the event has to be sent under it. Otherwise an
/// event without retries would fail although nobody had called its target.
#[tokio::test(start_paused = true)]
async fn an_event_is_sent_when_the_answer_to_its_claim_is_lost() {
    let world = World::new(3, true);
    let service = world.service();
    let mut request = test_request(seconds(10));
    request.retry.max_retries = 0;
    let (tenant, name) = (name("acme"), name("once"));
    service
        .create(tenant.clone(), name.clone(), request, None)
        .await
        .unwrap();
    *world.store.answers_to_lose.lock().unwrap() = 1;

    let (_worker, _) = world.start_worker(Settings {
        max_shards: 16,
        ..settings()
    });
    tokio::time::sleep(Duration::from_secs(200)).await;
    assert_eq!(world.target.attempts.lock().unwrap().len(), 1);
    let schedule = service.get(&tenant, &name).await.unwrap();
    assert!(
        matches!(schedule.state, State::Delivered { .. }),
        "{schedule:?}"
    );
}

/// Creates many events of one tenant and, due a second later, one of another.
/// Returns how late that one was, and how many of the others had been
/// attempted ten seconds after they were due.
async fn delay_behind_a_backlog(longest_answer: Duration) -> (Duration, usize) {
    const BACKLOG: usize = 3000;
    let world = World::with_target(4, true, longest_answer);
    let service = world.service();
    let start = 1000;
    let due_at = |start| {
        let mut request = test_request(seconds(start));
        request.window = crate::domain::Window::new(seconds(start), Duration::ZERO).unwrap();
        request
    };
    join_all((0..BACKLOG).map(|index| {
        let name = name(&format!("n{index}"));
        service.create("noisy".try_into().unwrap(), name, due_at(start), None)
    }))
    .await
    .into_iter()
    .for_each(|created| {
        created.unwrap();
    });
    service
        .create(name("quiet"), name("quiet"), due_at(start + 1), None)
        .await
        .unwrap();

    let (_worker, _) = world.start_worker(Settings {
        max_shards: 16,
        poll_limit: 100,
        max_in_flight: 200,
        max_in_flight_per_tenant: 50,
        ..settings()
    });
    tokio::time::sleep(seconds(start + 60).since(world.clock.now())).await;
    let attempts = world.target.attempts.lock().unwrap();
    let is_running = |attempt: &Attempt, now| {
        attempt.started <= now && attempt.ended.is_none_or(|ended| now < ended)
    };
    let most_at_once = attempts
        .iter()
        .map(|a| attempts.iter().filter(|b| is_running(b, a.started)).count())
        .max();
    // The noisy tenant's limit, and the quiet tenant's one event.
    assert!(most_at_once <= Some(51), "{most_at_once:?} at once");
    let quiet = attempts.iter().find(|a| a.schedule == name("quiet"));
    let early = attempts
        .iter()
        .filter(|a| a.started < seconds(start + 10))
        .count();
    (quiet.unwrap().started.since(seconds(start + 1)), early)
}

#[tokio::test(start_paused = true)]
async fn a_backlog_does_not_delay_other_tenants_when_its_target_is_slow() {
    let (delay, _) = delay_behind_a_backlog(Duration::from_secs(9)).await;
    assert!(delay < Duration::from_secs(8), "{delay:?}");
}

/// A free slot has to be used at once. Filling the 50 slots once per poll would
/// allow about 500 attempts in ten seconds.
#[tokio::test(start_paused = true)]
async fn a_backlog_clears_quickly_when_its_target_is_fast() {
    let (delay, early) = delay_behind_a_backlog(Duration::from_millis(20)).await;
    assert!(delay < Duration::from_secs(8), "{delay:?}");
    assert!(early > 1500, "only {early} were attempted");
}
