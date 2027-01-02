//! Runs whole servers against a store and a target that misbehave, and checks
//! that every promise still holds.
//!
//! Time is simulated and every random choice comes from one seed, so a run
//! takes a fraction of a second and a failing seed fails the same way each
//! time. To replay one:
//!
//! ```text
//! SIMULATION_SEED=17 cargo test -p cron-service simulation
//! ```

mod failure_messages;
mod pauses;
mod slow_targets;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use kv::{
    Attributes, Changes, Condition, IndexPage, IndexQuery, Key, KvError, KvStore, MemoryStore,
    Page, PartitionQuery, StoredItem, Version,
};
use tokio::task::JoinHandle;

use futures_util::future::join_all;

use super::*;
use crate::clock::TokioClock;
use crate::delivery::{DeliveryError, HeldSlots};
use crate::domain::{
    EventId, Listed, Name, Recurrence, Schedule, State, Target, Timestamp, Timing, Window,
};
use crate::service::{ScheduleService, ServiceError};
use crate::storage::{SHARD_COUNT, table_schema};
use crate::test_support::{name, seconds, test_request, test_targets};

use failure_messages::{SentMessage, ask_for_messages, next_check};

const SEEDS: u64 = 40;
const SCHEDULES: usize = 40;
const SERVERS: usize = 3;
const SHARDS: u64 = SHARD_COUNT as u64;

/// How long the target may take for one delivery.
const DELIVERY_TIMEOUT: Duration = Duration::from_secs(10);

/// Hosts whose names start with this never answer.
const HANGING: &str = "hanging";

fn settings() -> Settings {
    Settings {
        poll_interval: Duration::from_secs(1),
        poll_limit: 10,
        delivery_slots: 8,
        delivery_slots_per_tenant: 5,
        delivery_slots_per_target: 3,
        delivery_slots_per_host: 7,
        backlog_limit: 12,
        claim_length: Duration::from_secs(30),
        lease_length: Duration::from_secs(15),
        drain_timeout: Duration::from_secs(5),
    }
}

/// A store whose calls are slow, fail, or succeed without saying so. Some take
/// longer than a claim lasts, as if the server's machine had been suspended.
struct FaultyStore {
    inner: MemoryStore,
    random: Arc<Random>,
    fault_rate: f64,
    /// Ends the faults.
    has_recovered: AtomicBool,
    /// The answers to this many of the next writes are lost.
    answers_to_lose: Mutex<u32>,
    /// Fails every write of a schedule, as if the table was throttled.
    refuses_writes: AtomicBool,
    /// Lets every write of a lease take this long to answer.
    lease_answers: Mutex<Duration>,
    /// Lets queries of the leases and polls of this shard take long and fail.
    slow_shard: Mutex<Option<u32>>,
    counts: Counts,
}

/// How often the store was called.
#[derive(Default)]
struct Counts {
    all: AtomicU64,
    partition_queries: AtomicU64,
    index_queries: AtomicU64,
    schedule_reads: AtomicU64,
    schedule_writes: AtomicU64,
    /// Of message settings.
    setting_reads: AtomicU64,
    setting_writes: AtomicU64,
}

impl FaultyStore {
    async fn call<T>(
        &self,
        operation: impl Future<Output = Result<T, KvError>>,
    ) -> Result<T, KvError> {
        self.counts.all.fetch_add(1, Relaxed);
        self.delay().await;
        if self.random.fraction() < self.fault_rate() {
            return Err(KvError::Unavailable("request lost".to_owned()));
        }
        let result = operation.await;
        self.delay().await;
        if self.random.fraction() < self.fault_rate() {
            return Err(KvError::Unavailable("answer lost".to_owned()));
        }
        result
    }

    /// Answers like a store that has reached its call timeout.
    async fn time_out<T>() -> Result<T, KvError> {
        tokio::time::sleep(Duration::from_secs(2)).await;
        Err(KvError::Unavailable("timeout".to_owned()))
    }

    async fn write(
        &self,
        key: &Key,
        operation: impl Future<Output = Result<Version, KvError>>,
    ) -> Result<Version, KvError> {
        // Shard leases are written as well, and are not what the tests are
        // about.
        let is_schedule = key.partition.starts_with("schedule~");
        if is_schedule {
            self.counts.schedule_writes.fetch_add(1, Relaxed);
            if self.refuses_writes.load(Relaxed) {
                return self
                    .call(async { Err(KvError::Unavailable("throttled".to_owned())) })
                    .await;
            }
        }
        let version = self.call(operation).await?;
        if !is_schedule {
            let answer = *self.lease_answers.lock().unwrap();
            tokio::time::sleep(answer).await;
        }
        let mut answers_to_lose = self.answers_to_lose.lock().unwrap();
        if *answers_to_lose > 0 && is_schedule {
            *answers_to_lose -= 1;
            return Err(KvError::Unavailable("answer lost".to_owned()));
        }
        Ok(version)
    }

    fn fault_rate(&self) -> f64 {
        if self.has_recovered.load(Relaxed) {
            0.0
        } else {
            self.fault_rate
        }
    }

    async fn delay(&self) {
        let is_paused = self.random.fraction() < self.fault_rate() / 8.0;
        let longest_ms = if is_paused { 40_000.0 } else { 25.0 };
        let delay = Duration::from_millis((self.random.fraction() * longest_ms) as u64);
        tokio::time::sleep(delay).await;
    }
}

#[async_trait]
impl KvStore for FaultyStore {
    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        if key.partition.starts_with("schedule~") {
            self.counts.schedule_reads.fetch_add(1, Relaxed);
        }
        if key.partition.starts_with("failure-messages~") {
            self.counts.setting_reads.fetch_add(1, Relaxed);
        }
        self.call(self.inner.get(key)).await
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        self.counts.partition_queries.fetch_add(1, Relaxed);
        let result = self.call(self.inner.query(query)).await;
        if self.slow_shard.lock().unwrap().is_some() {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        result
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        self.counts.index_queries.fetch_add(1, Relaxed);
        let slow_shard = *self.slow_shard.lock().unwrap();
        if slow_shard.is_some_and(|shard| query.partition == i64::from(shard).into()) {
            return Self::time_out().await;
        }
        self.call(self.inner.query_index(query)).await
    }

    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        if key.partition.starts_with("failure-messages~") {
            self.counts.setting_writes.fetch_add(1, Relaxed);
        }
        self.write(key, self.inner.put(key, attributes, condition))
            .await
    }

    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        self.write(key, self.inner.update(key, changes, version))
            .await
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        self.call(self.inner.delete(key, version)).await
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Attempt {
    tenant: Name,
    schedule: Name,
    event_id: EventId,
    input: String,
    fire_at: Timestamp,
    /// The last moment at which the attempt was allowed to start.
    deadline: Timestamp,
    started: Timestamp,
    /// When the claim that the attempt was made under runs out.
    claimed_until: Timestamp,
    /// `None` if the server stopped before the attempt ended.
    ended: Option<Timestamp>,
    result: Option<Result<(), DeliveryError>>,
}

/// A target that records every call, and is healthy or not at random.
struct RecordingTarget {
    attempts: Mutex<Vec<Attempt>>,
    messages: Mutex<Vec<SentMessage>>,
    /// Refuses every event, or every failure message.
    refuses_events: AtomicBool,
    refuses_messages: AtomicBool,
    /// The paths where it answers nobody.
    hanging_paths: Mutex<HashSet<String>>,
    /// The schedules whose events it cannot handle, although it works.
    bad_events: Mutex<HashSet<Name>>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
    healthy: bool,
    /// The longest time an answer takes.
    longest_answer: Duration,
    /// How long an answer to one of these tenants takes instead.
    answer_times: Mutex<HashMap<Name, Duration>>,
}

impl RecordingTarget {
    fn new(
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
        healthy: bool,
        longest_answer: Duration,
    ) -> Self {
        Self {
            attempts: Mutex::default(),
            messages: Mutex::default(),
            refuses_events: AtomicBool::new(false),
            refuses_messages: AtomicBool::new(false),
            hanging_paths: Mutex::default(),
            bad_events: Mutex::default(),
            clock,
            random,
            healthy,
            longest_answer,
            answer_times: Mutex::default(),
        }
    }

    /// Takes its time and then answers, or does not.
    async fn answer(&self, tenant: &Name, target: &Target) -> Result<(), DeliveryError> {
        let choice = if self.healthy {
            0.0
        } else {
            self.random.fraction()
        };
        let fixed = self.answer_times.lock().unwrap().get(tenant).copied();
        let delay = fixed.unwrap_or_else(|| self.longest_answer.mul_f64(self.random.fraction()));
        tokio::time::sleep(delay).await;
        let hangs = self
            .hanging_paths
            .lock()
            .unwrap()
            .contains(target.url.path());
        if hangs || target.host().starts_with(HANGING) {
            std::future::pending::<()>().await;
        }
        match choice {
            c if c < 0.60 => Ok(()),
            c if c < 0.85 => Err(DeliveryError::Temporary("status 503".to_owned())),
            c if c < 0.90 => Err(DeliveryError::Permanent("status 400".to_owned())),
            // Never answers, so the server has to give up.
            _ => std::future::pending().await,
        }
    }
}

#[async_trait]
impl Deliver for RecordingTarget {
    async fn deliver(&self, schedule: &Schedule, _: HeldSlots) -> Result<(), DeliveryError> {
        let State::Delivering { claimed_until, .. } = schedule.progress.state else {
            panic!("delivered without a claim: {schedule:?}");
        };
        let index = {
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push(Attempt {
                tenant: schedule.tenant.clone(),
                schedule: schedule.name.clone(),
                event_id: schedule.event_id(),
                input: schedule.request.target.input.clone(),
                fire_at: schedule.fire_at(),
                deadline: schedule.deadline(),
                started: self.clock.now(),
                claimed_until,
                ended: None,
                result: None,
            });
            attempts.len() - 1
        };
        let target = &schedule.request.target;
        let mut result = self.answer(&schedule.tenant, target).await;
        if self.refuses_events.load(Relaxed) {
            result = Err(DeliveryError::Permanent("status 400".to_owned()));
        }
        if self.bad_events.lock().unwrap().contains(&schedule.name) {
            result = Err(DeliveryError::Temporary("status 500".to_owned()));
        }
        let mut attempts = self.attempts.lock().unwrap();
        attempts[index].ended = Some(self.clock.now());
        attempts[index].result = Some(result.clone());
        result
    }

    async fn tell(
        &self,
        tenant: &Name,
        message: &Target,
        _id: &str,
        _slots: HeldSlots,
    ) -> Result<(), DeliveryError> {
        let index = {
            let mut messages = self.messages.lock().unwrap();
            messages.push(SentMessage {
                tenant: tenant.clone(),
                sent: self.clock.now(),
                body: serde_json::from_str(&message.input).unwrap(),
                is_accepted: false,
            });
            messages.len() - 1
        };
        self.answer(tenant, message).await?;
        if self.refuses_messages.load(Relaxed) {
            return Err(DeliveryError::Temporary("status 503".to_owned()));
        }
        self.messages.lock().unwrap()[index].is_accepted = true;
        Ok(())
    }
}

struct World {
    clock: Arc<TokioClock>,
    /// The clock that servers see.
    server_clock: Arc<dyn Clock>,
    random: Arc<Random>,
    random_without_spread: Arc<Random>,
    store: Arc<FaultyStore>,
    target: Arc<RecordingTarget>,
    delivery_timeout: Duration,
    metrics: Metrics,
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
            // Longer than a poll interval, so that servers see schedules
            // that they have just claimed or finished.
            .with_index_lag(Duration::from_secs(3));
        Self {
            store: Arc::new(FaultyStore {
                inner,
                random: random.clone(),
                fault_rate: if healthy { 0.0 } else { 0.03 },
                has_recovered: AtomicBool::new(false),
                answers_to_lose: Mutex::new(0),
                refuses_writes: AtomicBool::new(false),
                lease_answers: Mutex::default(),
                slow_shard: Mutex::default(),
                counts: Counts::default(),
            }),
            target: Arc::new(RecordingTarget::new(
                clock.clone(),
                random.clone(),
                healthy,
                longest_answer,
            )),
            delivery_timeout: DELIVERY_TIMEOUT,
            metrics: Metrics::new().unwrap(),
            server_clock: clock.clone(),
            clock,
            random,
            random_without_spread: Arc::new(Random::that_picks_the_start(seed)),
        }
    }

    fn storage(&self) -> Arc<ScheduleStorage> {
        let retention = Duration::from_secs(7 * 24 * 60 * 60);
        Arc::new(ScheduleStorage::new(self.store.clone(), retention))
    }

    fn message_settings(&self) -> MessageSettingStorage {
        MessageSettingStorage::new(self.store.clone())
    }

    fn service(&self) -> ScheduleService {
        self.service_with(self.random.clone())
    }

    /// Its schedules without a window fire at the first second of their minute. So a
    /// test knows when, and has the worst case for the load.
    fn service_without_spread(&self) -> ScheduleService {
        self.service_with(self.random_without_spread.clone())
    }

    fn service_with(&self, random: Arc<Random>) -> ScheduleService {
        ScheduleService::new(
            self.storage(),
            usize::MAX,
            usize::MAX,
            Arc::new(test_targets(self.store.clone(), false)),
            self.clock.clone(),
            random,
            Metrics::new().unwrap(),
        )
    }

    fn start_server(&self, settings: Settings) -> (JoinHandle<()>, CancellationToken) {
        self.start_server_with(self.target.clone(), settings)
    }

    fn start_server_with(
        &self,
        target: Arc<dyn Deliver>,
        settings: Settings,
    ) -> (JoinHandle<()>, CancellationToken) {
        let dispatcher = Dispatcher::new(
            settings,
            Dependencies {
                schedules: self.storage(),
                leases: LeaseStorage::new(self.store.clone()),
                message_settings: self.message_settings(),
                target,
                delivery_timeout: self.delivery_timeout,
                clock: self.server_clock.clone(),
                random: self.random.clone(),
                metrics: self.metrics.clone(),
            },
        );
        let stop = CancellationToken::new();
        (tokio::spawn(dispatcher.run(stop.clone())), stop)
    }

    /// Runs a server that keeps crashing, or stopping in an orderly way, and
    /// coming back.
    async fn run_unreliable_server(&self) {
        loop {
            let (server, stop) = self.start_server(settings());
            self.sleep_up_to(Duration::from_secs(120)).await;
            if self.random.fraction() < 0.5 {
                server.abort();
            } else {
                stop.cancel();
            }
            if let Err(end) = server.await {
                assert!(end.is_cancelled(), "a server stopped by itself: {end}");
            }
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
    /// The names in the lists of failed schedules.
    listed_as_failed: Vec<Name>,
    attempts: Vec<Attempt>,
    messages: Vec<SentMessage>,
}

/// Creates schedules, cancels some of them, and runs unreliable servers until
/// every schedule has finished.
async fn simulate(seed: u64) -> Outcome {
    let world = World::new(seed, false);
    let service = world.service();
    let tenant = |index: usize| name(["acme", "globex"][index % 2]);
    let schedule_name = |index: usize| name(&format!("s{index}"));

    let client = async {
        for tenant in ["acme", "globex"] {
            ask_for_messages(&world, tenant, "messages.example").await;
        }
        for index in 0..SCHEDULES {
            let start = seconds((world.random.fraction() * 600.0) as i64);
            until_answered(|| {
                let token = Some(format!("token-{index}").try_into().unwrap());
                let mut request = test_request(start);
                let host = ["one.example", "two.example", "three.example"][index % 3];
                request.target.url.set_host(Some(host)).unwrap();
                service.create(tenant(index), schedule_name(index), request, token)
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
            tokio::time::sleep(schedule.first_fire_at.since(world.clock.now())).await;
            world.sleep_up_to(Duration::from_secs(8)).await;
            #[expect(
                clippy::let_underscore_must_use,
                reason = "the delivery may have started or finished"
            )]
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
            let finished = schedules.iter().all(|s| s.progress.finished_at().is_some());
            // Also long enough for the indexes to catch up.
            tokio::time::sleep(Duration::from_secs(30)).await;
            let checks = [
                next_check(&world, "acme").await,
                next_check(&world, "globex").await,
            ];
            if finished && checks == [None, None] {
                return (schedules, list_failed(&service).await);
            }
            assert!(
                world.clock.now() < seconds(4 * 60 * 60),
                "some schedules never finish: {schedules:#?}"
            );
        }
    };
    let servers = join_all((0..SERVERS).map(|_| world.run_unreliable_server()));
    let (schedules, listed_as_failed) = tokio::select! {
        biased;
        result = client => result,
        _ = servers => unreachable!("servers run forever"),
    };
    let attempts = world.target.attempts.lock().unwrap().clone();
    let messages = world.target.messages.lock().unwrap().clone();
    Outcome {
        schedules,
        listed_as_failed,
        attempts,
        messages,
    }
}

/// Reads all pages of the lists of failed schedules, for both tenants.
async fn list_failed(service: &ScheduleService) -> Vec<Name> {
    const FAILED: Listed = Listed::Failed { since: None };
    let mut listed = Vec::new();
    for tenant in ["acme", "globex"].map(name) {
        let mut after = None;
        loop {
            let page = until_answered(|| service.list(&tenant, &FAILED, 3, after.as_ref()))
                .await
                .unwrap();
            listed.extend(page.schedules.into_iter().map(|schedule| schedule.name));
            after = page.next;
            if after.is_none() {
                break;
            }
        }
    }
    listed.sort();
    listed
}

fn check(outcome: &Outcome) {
    let failed = outcome
        .schedules
        .iter()
        .filter(|schedule| matches!(schedule.progress.state, State::Failed { .. }));
    let mut failed: Vec<_> = failed.map(|schedule| schedule.name.clone()).collect();
    failed.sort();
    assert_eq!(
        outcome.listed_as_failed, failed,
        "the wrong ones are listed"
    );
    let has_failed = |schedule: &&Schedule| matches!(schedule.progress.state, State::Failed { .. });
    let failed = outcome.schedules.iter().filter(has_failed);
    let failed: BTreeSet<_> = failed
        .map(|schedule| (schedule.tenant.clone(), schedule.name.clone()))
        .collect();
    let messages = outcome.messages.iter();
    let told: BTreeSet<_> = messages
        .filter(|message| message.is_accepted)
        .flat_map(|message| {
            message
                .names()
                .into_iter()
                .map(|name| (message.tenant.clone(), name))
        })
        .collect();
    assert_eq!(told, failed, "the tenants were told of the wrong ones");

    for schedule in &outcome.schedules {
        let attempts: Vec<_> = outcome
            .attempts
            .iter()
            .filter(|attempt| attempt.schedule == schedule.name)
            .collect();
        let context = format!("{schedule:#?}\n{attempts:#?}");
        let request = &schedule.request;

        let latest = schedule.first_fire_at.plus(request.retry.max_age());
        for attempt in &attempts {
            assert!(attempt.started >= schedule.time(), "early: {context}");
            assert!(attempt.started <= latest, "too late: {context}");
            assert!(
                attempt.started.plus(DELIVERY_TIMEOUT) <= attempt.claimed_until,
                "could outlast its claim: {context}"
            );
        }
        assert!(
            attempts.len() <= schedule.progress.attempts as usize
                && schedule.progress.attempts <= request.retry.max_attempts(),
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
        match schedule.progress.state {
            State::Delivered { .. } => assert!(accepted, "not delivered: {context}"),
            State::Failed { .. } => assert!(
                refused || schedule.progress.attempts == request.retry.max_attempts(),
                "gave up early: {context}"
            ),
            State::Canceled { at } => assert!(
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
    check_seeds(|seed| check(&run(seed)));
}

/// Runs `check` for the seed that the environment asks for, or for many.
fn check_seeds(check: impl Fn(u64) + Sync) {
    let seeds = match std::env::var("SIMULATION_SEED") {
        Ok(seed) => {
            let seed = seed.parse().unwrap();
            seed..seed + 1
        }
        Err(_) => 0..SEEDS,
    };
    // Each seed gets a runtime of its own, so seeds can run side by side.
    let failed: Vec<u64> = std::thread::scope(|scope| {
        let check = &check;
        let runs: Vec<_> = seeds
            .map(|seed| (seed, scope.spawn(move || check(seed))))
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
    block_on(simulate(seed))
}

/// Runs in simulated time, on a runtime of its own.
fn block_on<T>(future: impl Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(future)
}

/// The promise behind the margin that `Window` keeps free at its end. Without a window,
/// it holds for the minute.
#[tokio::test(start_paused = true)]
async fn events_stay_in_their_window_when_a_server_crashes() {
    for window in [Duration::ZERO, Duration::from_secs(60)] {
        check_a_crash_within_a_minute(window).await;
    }
}

async fn check_a_crash_within_a_minute(window: Duration) {
    let world = World::new(1, true);
    let service = world.service();
    let start = seconds(100);
    for index in 0..30 {
        let mut request = test_request(start);
        request.timing = Timing::Once(Window::new(start, window).unwrap());
        service
            .create(name("acme"), name(&format!("s{index}")), request, None)
            .await
            .unwrap();
    }
    let everything = Settings {
        delivery_slots: 100,
        delivery_slots_per_tenant: 100,
        delivery_slots_per_target: 100,
        delivery_slots_per_host: 100,
        ..settings()
    };
    let (crashing, _) = world.start_server(everything.clone());
    tokio::time::sleep(Duration::from_secs(1)).await;
    let (_spare, _) = world.start_server(everything);

    let until_crash = seconds(115).since(world.clock.now());
    tokio::time::sleep(until_crash).await;
    let before = world.target.attempts.lock().unwrap().len();
    crashing.abort();
    tokio::time::sleep(Duration::from_secs(120)).await;

    let end = start.plus(Duration::from_secs(60));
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

/// Callers name a minute, and very many of them name the same one. Neither the servers
/// nor the targets may get all of that at its first second.
#[tokio::test(start_paused = true)]
async fn the_events_of_a_minute_are_spread_over_half_of_it() {
    const SCHEDULES: usize = 3000;
    const HOUR: i64 = 3600;
    let world = World::with_target(1, true, Duration::from_millis(200));
    sleep_until(&world, seconds(60)).await;
    let service = world.service();
    join_all((0..SCHEDULES).map(async |index| {
        let mut request = test_request(seconds(0));
        request.timing = every("cron(0 * * * ? *)", 0);
        let created = service.create(name(&format!("t{index}")), name("a"), request, None);
        created.await.unwrap();
    }))
    .await;
    sleep_until(&world, seconds(HOUR - 10)).await;
    let _server = world.start_server(Settings::default());
    sleep_until(&world, seconds(2 * HOUR + 60)).await;

    let attempts = world.target.attempts.lock().unwrap();
    let mut delays = HashMap::new();
    let mut by_second = [[0; 30]; 2];
    for attempt in attempts.iter() {
        let late = attempt.started.since(attempt.fire_at);
        assert!(late < Duration::from_millis(200), "{attempt:?}");
        let run = attempt.fire_at.as_seconds() / HOUR - 1;
        let delay = attempt.fire_at.since(seconds((run + 1) * HOUR));
        by_second[run as usize][delay.as_secs().min(29) as usize] += 1;
        // Every run of a schedule fires equally long after its time.
        let first = *delays.entry(&attempt.tenant).or_insert(delay);
        assert_eq!(first, delay, "{attempt:?}");
    }
    assert_eq!(attempts.len(), 2 * SCHEDULES);
    for run in by_second {
        // 100 on average.
        assert!(
            run.iter().all(|count| (50..=150).contains(count)),
            "{run:?}"
        );
    }
}

/// Room for 50 deliveries of each tenant, which may all go to one target.
fn large_server() -> Settings {
    Settings {
        poll_limit: 100,
        delivery_slots: 200,
        delivery_slots_per_tenant: 50,
        delivery_slots_per_target: 50,
        delivery_slots_per_host: 200,
        backlog_limit: 10_000,
        ..settings()
    }
}

/// Creates events of one tenant that are all due at `start`.
async fn create_many(world: &World, tenant: &str, count: usize, start: i64) {
    let service = world.service_without_spread();
    let mut request = test_request(seconds(start));
    request.timing = at_once(start);
    let calls = (0..count).map(|index| {
        let name = name(&format!("{tenant}-{index}"));
        service.create(tenant.try_into().unwrap(), name, request.clone(), None)
    });
    for created in join_all(calls).await {
        created.unwrap();
    }
}

/// Needs a service that does not spread events over their minute.
fn at_once(start: i64) -> Timing {
    Timing::Once(Window::new(seconds(start), Duration::ZERO).unwrap())
}

async fn sleep_until(world: &World, time: Timestamp) {
    tokio::time::sleep(time.since(world.clock.now())).await;
}

/// How long after `from` each tenant's last event was first attempted, and how
/// many of its events were attempted.
fn progress(world: &World, tenant: &str, from: Timestamp) -> (Duration, usize) {
    let attempts = world.target.attempts.lock().unwrap();
    let of_tenant = attempts.iter().filter(|a| a.tenant == name(tenant));
    let last = of_tenant.clone().map(|a| a.started).max().unwrap_or(from);
    (last.since(from), of_tenant.count())
}

/// More events are due than a server may keep, for one tenant with many and for
/// many with one each.
#[tokio::test(start_paused = true)]
async fn a_full_backlog_loses_nothing_and_keeps_the_slots_busy() {
    let world = World::with_target(1, true, Duration::from_millis(100));
    create_many(&world, "large", 500, 1000).await;
    for index in 0..3000 {
        create_many(&world, &format!("small-{index}"), 1, 1000).await;
    }
    sleep_until(&world, seconds(990)).await;
    let _server = world.start_server(Settings {
        backlog_limit: 400,
        ..large_server()
    });
    sleep_until(&world, seconds(1060)).await;
    let attempts = world.target.attempts.lock().unwrap();
    let events: HashSet<_> = attempts.iter().map(|a| a.event_id.as_str()).collect();
    assert_eq!((attempts.len(), events.len()), (3500, 3500));
    // The 200 slots could do this in about four seconds if every event was in
    // memory.
    let last = attempts.iter().map(|a| a.started).max().unwrap();
    let took = last.since(seconds(1000));
    assert!(took < Duration::from_secs(20), "{took:?}");
}

/// Takes the log lines of the thread that it is made on.
fn record_logs() -> (std::io::PipeReader, tracing::subscriber::DefaultGuard) {
    let (reader, writer) = std::io::pipe().unwrap();
    let logs = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::WARN)
        .with_ansi(false)
        .with_writer(Mutex::new(writer))
        .finish();
    (reader, tracing::subscriber::set_default(logs))
}

/// The number that was agreed on is 10,000. Nothing is refused beyond it.
#[tokio::test(start_paused = true)]
async fn a_tenant_with_more_runs_than_agreed_is_named_once() {
    let world = World::with_target(1, true, Duration::from_millis(50));
    create_many(&world, "busy", 10_002, 1000).await;
    create_many(&world, "calm", 100, 1000).await;
    sleep_until(&world, seconds(990)).await;
    let (mut logs, recording) = record_logs();
    let _server = world.start_server(large_server());
    sleep_until(&world, seconds(1100)).await;
    assert_eq!(world.target.attempts.lock().unwrap().len(), 10_102);
    drop(recording);
    let mut text = String::new();
    std::io::Read::read_to_string(&mut logs, &mut text).unwrap();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 1, "{text}");
    assert!(lines[0].contains("a tenant has more runs today than was agreed"));
    assert!(lines[0].contains("tenant=busy"), "{text}");
}

/// An event that a poll has found in advance starts when it is due, and not
/// when the next poll comes.
#[tokio::test(start_paused = true)]
async fn events_start_on_time() {
    let world = World::with_target(1, true, Duration::from_millis(100));
    for time in 1000..1060 {
        create_many(&world, &format!("tenant-{time}"), 1, time).await;
    }
    sleep_until(&world, seconds(980)).await;
    let _server = world.start_server(large_server());
    sleep_until(&world, seconds(1070)).await;
    let attempts = world.target.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 60);
    for attempt in attempts.iter() {
        let due_at = attempt.tenant.as_str().strip_prefix("tenant-").unwrap();
        let due_at = seconds(due_at.parse().unwrap());
        let delay = attempt.started.since(due_at);
        // Two store calls, to read the schedule and to claim it.
        assert!(
            attempt.started >= due_at && delay < Duration::from_millis(200),
            "{attempt:?}"
        );
    }
}

/// Neither a shard whose polls time out nor slow renewals of the leases may
/// hold up the events in the other shards.
#[tokio::test(start_paused = true)]
async fn a_slow_shard_does_not_delay_the_others() {
    const SLOW: u32 = 3;
    let world = World::with_target(1, true, Duration::from_millis(100));
    for time in 1000..1200 {
        create_many(&world, &format!("tenant-{time}"), 1, time).await;
    }
    *world.store.slow_shard.lock().unwrap() = Some(SLOW);
    sleep_until(&world, seconds(970)).await;
    let _server = world.start_server(large_server());
    sleep_until(&world, seconds(1210)).await;
    let query = IndexQuery {
        index: "due".to_owned(),
        partition: i64::from(SLOW).into(),
        up_to: seconds(2000).as_millis().into(),
        limit: 1000,
        cursor: None,
    };
    let left = world.store.inner.query_index(&query).await.unwrap();
    let left = left.entries.len();
    let attempts = world.target.attempts.lock().unwrap();
    assert!(left > 0);
    assert_eq!(attempts.len() + left, 200);
    for attempt in attempts.iter() {
        let due_at = attempt.tenant.as_str().strip_prefix("tenant-").unwrap();
        let due_at = seconds(due_at.parse().unwrap());
        let delay = attempt.started.since(due_at);
        assert!(delay < Duration::from_millis(200), "{attempt:?}");
    }
}

/// Fails at once, and for one tenant leaves something behind that goes on for
/// a while, like the lookup of a name that does not resolve.
struct LingeringTarget {
    lingers: Duration,
    clock: Arc<dyn Clock>,
    lingering: Arc<AtomicU64>,
    most_lingering: AtomicU64,
    /// When the attempts for the other tenants started.
    others: Mutex<Vec<(Name, Timestamp)>>,
}

#[async_trait]
impl Deliver for LingeringTarget {
    async fn deliver(&self, schedule: &Schedule, slots: HeldSlots) -> Result<(), DeliveryError> {
        if schedule.tenant != name("lingering") {
            let attempt = (schedule.name.clone(), self.clock.now());
            self.others.lock().unwrap().push(attempt);
            return Ok(());
        }
        let count = self.lingering.fetch_add(1, Relaxed) + 1;
        self.most_lingering.fetch_max(count, Relaxed);
        let (lingering, lingers) = (self.lingering.clone(), self.lingers);
        tokio::spawn(async move {
            tokio::time::sleep(lingers).await;
            lingering.fetch_sub(1, Relaxed);
            drop(slots);
        });
        Err(DeliveryError::Temporary("could not connect".to_owned()))
    }

    async fn tell(&self, _: &Name, _: &Target, _: &str, _: HeldSlots) -> Result<(), DeliveryError> {
        panic!("nobody has asked for messages")
    }
}

#[tokio::test(start_paused = true)]
async fn work_left_behind_by_deliveries_counts_toward_the_limits() {
    let world = World::new(1, true);
    create_many(&world, "lingering", 500, 1000).await;
    for time in 1000..1060 {
        create_many(&world, &format!("tenant-{time}"), 1, time).await;
    }
    let target = Arc::new(LingeringTarget {
        lingers: Duration::from_secs(30),
        clock: world.clock.clone(),
        lingering: Arc::default(),
        most_lingering: AtomicU64::new(0),
        others: Mutex::default(),
    });
    let settings = Settings {
        delivery_slots_per_target: 50,
        ..large_server()
    };
    let _server = world.start_server_with(target.clone(), settings);
    sleep_until(&world, seconds(1010).plus(Duration::from_millis(500))).await;
    // The deliveries have ended, and the metric shows why others wait.
    assert_eq!(world.metrics.slots_in_use.get(), 50);
    sleep_until(&world, seconds(1070)).await;
    assert_eq!(target.most_lingering.load(Relaxed), 50);
    assert_eq!(target.others.lock().unwrap().len(), 60);
}

/// Otherwise the slot would stay idle until the next poll.
#[tokio::test(start_paused = true)]
async fn a_slot_that_is_freed_late_is_used_at_once() {
    let world = World::new(1, true);
    // One more, and the server would pause the endpoint, because all of them fail.
    const COUNT: usize = 4;
    create_many(&world, "lingering", COUNT, 1000).await;
    let target = Arc::new(LingeringTarget {
        lingers: Duration::from_millis(200),
        clock: world.clock.clone(),
        lingering: Arc::default(),
        most_lingering: AtomicU64::new(0),
        others: Mutex::default(),
    });
    let one_at_a_time = Settings {
        poll_interval: Duration::from_secs(60),
        delivery_slots_per_target: 1,
        ..large_server()
    };
    sleep_until(&world, seconds(990)).await;
    let _server = world.start_server_with(target, one_at_a_time);
    // Each takes at most 0.3 seconds with its store calls.
    sleep_until(&world, seconds(1002)).await;
    let text = world.metrics.render().unwrap();
    let retried = format!(r#"cron_attempts_total{{outcome="retried"}} {COUNT}"#);
    assert!(text.contains(&retried), "{text}");
}

/// A clock that is set back once, by a tenth of a second.
struct CorrectedClock {
    inner: Arc<dyn Clock>,
    corrected_at: Timestamp,
}

impl Clock for CorrectedClock {
    fn now(&self) -> Timestamp {
        let now = self.inner.now();
        if now < self.corrected_at {
            now
        } else {
            now.minus(Duration::from_millis(100))
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_event_is_not_delayed_when_the_clock_is_set_back() {
    let mut world = World::new(1, true);
    create_many(&world, "acme", 1, 1000).await;
    world.server_clock = Arc::new(CorrectedClock {
        inner: world.clock.clone(),
        // Between the start of the event and its claim.
        corrected_at: seconds(1000).plus(Duration::from_millis(1)),
    });
    let _server = world.start_server(large_server());
    sleep_until(&world, seconds(1020)).await;
    let attempts = world.target.attempts.lock().unwrap();
    let delay = attempts[0].started.since(seconds(1000));
    assert!(delay < Duration::from_millis(200), "{delay:?}");
}

/// Tenants with random backlogs and targets of random speed share a server.
/// Each has to get through its backlog about as fast as its own limit allows,
/// whatever the others do, and no event may be written to while it waits.
#[test]
fn every_tenant_gets_all_of_its_capacity() {
    std::thread::scope(|scope| {
        for seed in 0..8 {
            scope.spawn(move || block_on(check_capacity(seed)));
        }
    });
}

async fn check_capacity(seed: u64) {
    let world = World::new(seed, true);
    let start = seconds(1000);
    let mut tenants = Vec::new();
    for tenant in ["a", "b", "c"] {
        let millis = 10_f64.powf(1.0 + 3.0 * world.random.fraction());
        let answer = Duration::from_millis(millis as u64);
        // What takes the tenant's 50 slots up to about a minute.
        let most = (60.0 * 50.0 / (answer.as_secs_f64() + 0.1)).min(3000.0);
        let count = 1 + (most * world.random.fraction()) as usize;
        world
            .target
            .answer_times
            .lock()
            .unwrap()
            .insert(name(tenant), answer);
        create_many(&world, tenant, count, 1000).await;
        tenants.push((tenant, answer, count));
    }
    // The server may also come late, after an outage.
    let late = Duration::from_secs((world.random.fraction() * 3000.0) as u64);
    let begin = start.plus(late);
    sleep_until(&world, begin).await;
    let writes_before = world.store.counts.schedule_writes.load(Relaxed);
    let _server = world.start_server(large_server());
    tokio::time::sleep(Duration::from_secs(120)).await;

    for (tenant, answer, count) in &tenants {
        // Each event also takes some store calls, of about 75 ms together.
        let rounds = count.div_ceil(50) as u32;
        let expected = (*answer + Duration::from_millis(100)) * rounds;
        let (took, attempted) = progress(&world, tenant, begin);
        let context = format!("seed {seed}, late {late:?}, {tenant}: {tenants:?}");
        assert_eq!(attempted, *count, "{context}");
        assert!(
            took < expected * 3 / 2 + Duration::from_secs(3),
            "{took:?} instead of {expected:?}; {context}"
        );
    }
    // One write claims an event and another records how it went.
    let events: usize = tenants.iter().map(|(_, _, count)| count).sum();
    let writes = world.store.counts.schedule_writes.load(Relaxed) - writes_before;
    assert_eq!(writes, 2 * events as u64, "seed {seed}");
}

/// Events that have waited until shortly before their deadline, for example
/// in an outage, are all sent if there is time to.
#[tokio::test(start_paused = true)]
async fn a_late_backlog_does_not_expire_while_there_is_capacity() {
    let world = World::with_target(1, true, Duration::from_millis(100));
    create_many(&world, "acme", 3000, 1000).await;
    let deadline = seconds(1000).plus(test_request(seconds(1000)).retry.max_age());
    let begin = Timestamp::from_millis(deadline.as_millis() - 30_000);
    sleep_until(&world, begin).await;
    let _server = world.start_server(large_server());
    sleep_until(&world, deadline.plus(Duration::from_secs(60))).await;
    let (took, attempted) = progress(&world, "acme", begin);
    assert_eq!(attempted, 3000, "after {took:?}");
}

/// A server keeps a limited number of schedules in memory for each tenant.
/// Once those have started it has to look for more, and not wait for the next
/// regular poll.
#[tokio::test(start_paused = true)]
async fn a_tenant_does_not_run_dry_between_polls() {
    let world = World::with_target(1, true, Duration::from_millis(20));
    create_many(&world, "acme", 3000, 1000).await;
    sleep_until(&world, seconds(1000)).await;
    let _server = world.start_server(Settings {
        poll_interval: Duration::from_secs(5),
        poll_limit: 500,
        ..large_server()
    });
    tokio::time::sleep(Duration::from_secs(60)).await;
    let (took, attempted) = progress(&world, "acme", seconds(1000));
    assert_eq!(attempted, 3000);
    // With 500 schedules for each regular poll it would take 25 seconds.
    assert!(took < Duration::from_secs(12), "{took:?}");
}

/// A store in trouble gets a load that depends on the number of slots, and not
/// on how much is due.
#[tokio::test(start_paused = true)]
async fn failing_writes_do_not_cause_more_load() {
    for backlog in [200, 2000] {
        let world = World::new(1, true);
        for tenant in ["a", "b", "c", "d", "e"] {
            create_many(&world, tenant, backlog, 1000).await;
        }
        world.store.refuses_writes.store(true, Relaxed);
        sleep_until(&world, seconds(1000)).await;
        let _server = world.start_server(large_server());
        tokio::time::sleep(Duration::from_secs(5)).await;
        let before = world.store.counts.all.load(Relaxed);
        tokio::time::sleep(Duration::from_secs(20)).await;
        let per_second = (world.store.counts.all.load(Relaxed) - before) / 20;
        // Per second, each of 200 slots reads, writes, and reads again to see
        // whether the write worked. Up to ten polls query each shard.
        assert!(per_second <= 200 * 3 + 10 * SHARDS, "{per_second} calls/s");

        // Nothing is lost, and work continues once the store has recovered.
        world.store.refuses_writes.store(false, Relaxed);
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(world.target.attempts.lock().unwrap().len(), 5 * backlog);
    }
}

#[tokio::test(start_paused = true)]
async fn an_idle_server_makes_the_same_few_calls_all_the_time() {
    let world = World::new(1, true);
    let _server = world.start_server(large_server());
    tokio::time::sleep(Duration::from_secs(20)).await;
    let counts = &world.store.counts;
    let read = || [&counts.index_queries, &counts.partition_queries].map(|c| c.load(Relaxed));
    let before = read();
    tokio::time::sleep(Duration::from_secs(60)).await;
    let after = read();
    // One query per shard and second, and one for the leases every 5 seconds.
    let polls = (after[0] - before[0]) / SHARDS;
    assert!((50..=70).contains(&polls), "{polls} polls");
    let renewals = after[1] - before[1];
    assert!((9..=15).contains(&renewals), "{renewals} lease queries");
}

/// Schedules that this release cannot read are left exactly as they are, and
/// hide nothing even if they fill many pages.
#[tokio::test(start_paused = true)]
async fn unreadable_schedules_do_not_block_their_shard() {
    let world = World::new(1, true);
    let mut unreadable = Vec::new();
    // More than one page for each shard.
    for index in 0..i64::from(SHARD_COUNT) * 12 {
        let key = Key::new(format!("schedule~broken~{index}"), "schedule");
        let attributes = Attributes::from([
            (
                "dueShard".to_owned(),
                (index % i64::from(SHARD_COUNT)).into(),
            ),
            ("dueAt".to_owned(), 0.into()),
            ("schedule".to_owned(), "{}".into()),
        ]);
        let put = world.store.inner.put(&key, attributes, Condition::Absent);
        unreadable.push((key.clone(), put.await.unwrap()));
    }
    create_many(&world, "good", 100, 1000).await;
    sleep_until(&world, seconds(1000)).await;
    let _server = world.start_server(Settings {
        poll_limit: 10,
        ..large_server()
    });
    tokio::time::sleep(Duration::from_secs(60)).await;
    let (took, attempted) = progress(&world, "good", seconds(1000));
    assert_eq!(attempted, 100);
    assert!(took < Duration::from_secs(5), "{took:?}");
    // They have been due since 0, and somebody has to look at them.
    assert!(oldest_due(&world) >= 1050.0);
    for (key, version) in unreadable {
        let item = world.store.inner.get(&key).await.unwrap().unwrap();
        assert_eq!(item.version, version);
    }
}

/// The due index lists a schedule during an attempt too. A server that takes over
/// must neither send its event nor read it over and over before the claim has ended.
#[tokio::test(start_paused = true)]
async fn a_claimed_schedule_is_read_once_until_its_claim_ends() {
    const COUNT: usize = 50;
    let world = World::with_target(1, true, Duration::ZERO);
    let slow = (name("slow"), Duration::from_secs(9));
    world.target.answer_times.lock().unwrap().extend([slow]);
    create_many(&world, "slow", COUNT, 1000).await;
    sleep_until(&world, seconds(970)).await;
    let (first, _) = world.start_server(large_server());
    sleep_until(&world, seconds(1003)).await;
    first.abort();
    let attempts = || world.target.attempts.lock().unwrap().clone();
    let of_first = attempts();
    assert_eq!(of_first.len(), COUNT);

    let reads = || world.store.counts.schedule_reads.load(Relaxed);
    let before = reads();
    let _second = world.start_server(large_server());
    sleep_until(&world, seconds(1029)).await;
    assert_eq!(attempts().len(), COUNT);
    assert_eq!(reads() - before, COUNT as u64);

    sleep_until(&world, seconds(1060)).await;
    let again = attempts().split_off(COUNT);
    assert_eq!(again.len(), COUNT);
    for attempt in again {
        let claim = of_first.iter().find(|a| a.schedule == attempt.schedule);
        let waited = attempt.started.since(claim.unwrap().claimed_until);
        assert!(attempt.started >= claim.unwrap().claimed_until);
        assert!(waited <= Duration::from_secs(2), "{waited:?}");
    }
}

/// What the metric shows that operators are told to watch.
fn oldest_due(world: &World) -> f64 {
    let text = world.metrics.render().unwrap();
    let line = text
        .lines()
        .find(|line| line.starts_with("cron_oldest_due_seconds "));
    line.unwrap().rsplit(' ').next().unwrap().parse().unwrap()
}

/// Otherwise every slow target would look like a server that is behind.
#[tokio::test(start_paused = true)]
async fn an_event_that_is_being_delivered_does_not_count_as_waiting() {
    let world = World::with_target(1, true, Duration::ZERO);
    let slow = (name("slow"), Duration::from_secs(9));
    world.target.answer_times.lock().unwrap().extend([slow]);
    create_many(&world, "slow", 5, 1000).await;
    sleep_until(&world, seconds(990)).await;
    let _server = world.start_server(large_server());
    for second in 1000..1020 {
        sleep_until(&world, seconds(second)).await;
        let shown = oldest_due(&world);
        assert!(shown <= 1.0, "{shown} s at {second}");
    }
    assert_eq!(progress(&world, "slow", seconds(1000)).1, 5);
}

#[tokio::test(start_paused = true)]
async fn the_metric_shows_how_long_the_oldest_event_has_waited() {
    let world = World::with_target(1, true, Duration::from_secs(9));
    create_many(&world, "slow", 3000, 1000).await;
    sleep_until(&world, seconds(1000)).await;
    let _server = world.start_server(large_server());
    for waited in [30, 60, 120] {
        sleep_until(&world, seconds(1000 + waited)).await;
        let shown = oldest_due(&world);
        assert!((shown - waited as f64).abs() <= 2.0, "{shown} s");
    }
}

/// It goes on until the others have its shards, and not much longer. Whatever it
/// has started by then, it finishes.
#[test]
fn a_server_that_stops_hands_its_work_over() {
    std::thread::scope(|scope| {
        for seed in 0..5 {
            scope.spawn(move || block_on(check_handover(seed, Duration::ZERO)));
            // The new holder has the leases some time before it knows.
            scope.spawn(move || block_on(check_handover(seed, Duration::from_millis(800))));
        }
    });
}

async fn check_handover(seed: u64, lease_answers: Duration) {
    let world = World::with_target(seed, true, Duration::from_millis(200));
    *world.store.lease_answers.lock().unwrap() = lease_answers;
    for time in 1000..1060 {
        create_many(&world, &format!("tenant-{time}"), 20, time).await;
    }
    sleep_until(&world, seconds(970)).await;
    // Records what the one that stops has sent.
    let own = Arc::new(RecordingTarget::new(
        world.clock.clone(),
        world.random.clone(),
        true,
        world.target.longest_answer,
    ));
    let (stopping, stop) = world.start_server_with(own.clone(), large_server());
    let _staying = [(); 2].map(|()| world.start_server(large_server()));
    sleep_until(&world, seconds(1020)).await;
    let before = own.attempts.lock().unwrap().len();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .expect("stops soon")
        .unwrap();
    let sent = own.attempts.lock().unwrap().clone();
    assert!(sent.len() > before, "seed {seed}: nothing after the signal");
    assert!(sent.iter().all(|attempt| attempt.result == Some(Ok(()))));

    sleep_until(&world, seconds(1070)).await;
    let all = [sent, world.target.attempts.lock().unwrap().clone()].concat();
    assert_eq!(all.len(), 60 * 20, "seed {seed}");
    let late = all
        .iter()
        .map(|attempt| attempt.started.since(attempt.fire_at));
    let latest = late.max().unwrap();
    assert!(
        latest < Duration::from_millis(300),
        "{latest:?}, seed {seed}"
    );
}

/// Servers join, stop and crash at random while the store misbehaves. Once that
/// ends, every shard has a holder and the running servers have equal shares.
#[test]
fn shards_are_shared_evenly_once_things_settle() {
    std::thread::scope(|scope| {
        for seed in 0..SEEDS {
            scope.spawn(move || block_on(check_sharing(seed)));
        }
    });
}

async fn check_sharing(seed: u64) {
    let world = World::new(seed, false);
    let mut servers = Vec::new();
    let most = 1 + (world.random.fraction() * 20.0) as usize;
    for _ in 0..60 {
        if servers.len() < most && world.random.fraction() < 0.6 {
            servers.push(world.start_server(settings()));
        } else if !servers.is_empty() {
            let index = (world.random.fraction() * servers.len() as f64) as usize;
            let (server, stop) = servers.swap_remove(index);
            if world.random.fraction() < 0.5 {
                server.abort();
            } else {
                stop.cancel();
            }
        }
        world.sleep_up_to(Duration::from_secs(10)).await;
    }
    if servers.is_empty() {
        servers.push(world.start_server(settings()));
    }
    world.store.has_recovered.store(true, Relaxed);
    // A call that hung before the recovery may take another 80 seconds. After
    // that, leases of crashed servers run out or a new server starts to count,
    // and two refreshes follow.
    tokio::time::sleep(Duration::from_secs(80 + 15 + 12)).await;

    let leases = LeaseStorage::new(world.store.clone());
    let now = world.clock.now();
    let leases = leases.list().await.unwrap();
    let mut shares: BTreeMap<_, _> = leases
        .servers
        .iter()
        .filter(|(_, entry)| now < entry.presence.until)
        .map(|(id, _)| (id.clone(), 0))
        .collect();
    assert_eq!(shares.len(), servers.len(), "seed {seed}");
    assert_eq!(leases.shards.len() as u64, SHARDS, "seed {seed}");
    for (shard, stored) in &leases.shards {
        assert!(now < stored.lease.until, "seed {seed}: {shard} is free");
        *shares.get_mut(&stored.lease.owner).unwrap() += 1;
    }
    let (most, least) = (shares.values().max(), shares.values().min());
    let difference = most.unwrap() - least.unwrap();
    assert!(difference <= 1, "seed {seed}: {shares:?}");
}

/// The targets, for a server that can reach none of them.
#[derive(Default)]
struct Unreachable {
    /// The events that it has attempted.
    events: Mutex<Vec<EventId>>,
}

#[async_trait]
impl Deliver for Unreachable {
    async fn deliver(&self, schedule: &Schedule, _: HeldSlots) -> Result<(), DeliveryError> {
        self.events.lock().unwrap().push(schedule.event_id());
        let message = "could not connect to the target";
        Err(DeliveryError::Temporary(message.to_owned()))
    }

    async fn tell(&self, _: &Name, _: &Target, _: &str, _: HeldSlots) -> Result<(), DeliveryError> {
        panic!("nobody has asked for messages")
    }
}

/// One of three servers has no network. Another one makes the next attempt for each of
/// its events, so a single retry is enough.
#[tokio::test(start_paused = true)]
async fn a_server_without_a_network_does_not_fail_its_events() {
    let world = World::new(1, true);
    let service = world.service();
    let event = |index: usize| name(&format!("event{index}"));
    for index in 0..1000 {
        let mut request = test_request(seconds(1000));
        request.retry.max_retries = 1;
        service
            .create(name("acme"), event(index), request, None)
            .await
            .unwrap();
    }
    let _good = [(); 2].map(|()| world.start_server(large_server()));
    let unreachable = Arc::new(Unreachable::default());
    let _bad = world.start_server_with(unreachable.clone(), large_server());
    sleep_until(&world, seconds(1400)).await;

    for index in 0..1000 {
        let schedule = service.get(&name("acme"), &event(index)).await.unwrap();
        let is_delivered = matches!(schedule.progress.state, State::Delivered { .. });
        assert!(is_delivered, "{schedule:?}");
    }
    let attempted = unreachable.events.lock().unwrap().len();
    assert!(
        attempted > 200,
        "the bad server had only {attempted} events"
    );
}

/// A retry can go to a shard of a server that has just crashed. It waits there until the
/// other server has taken over that shard, and no longer.
#[tokio::test(start_paused = true)]
async fn a_retry_waits_no_longer_than_for_a_takeover() {
    let world = World::new(1, true);
    let service = world.service_without_spread();
    let events = || (0..200).map(|index| name(&format!("event{index}")));
    for event in events() {
        let mut request = test_request(seconds(1000));
        request.timing = at_once(1000);
        request.retry.max_retries = 10;
        // With a path for each, no failure of one event holds back another.
        request.target.url.set_path(event.as_str());
        let created = service.create(name("acme"), event, request, None);
        created.await.unwrap();
    }
    let (crashing, _) = world.start_server(large_server());
    let _staying = world.start_server(large_server());
    world.target.bad_events.lock().unwrap().extend(events());
    sleep_until(&world, seconds(995)).await;
    crashing.abort();
    sleep_until(&world, seconds(1003)).await;
    world.target.bad_events.lock().unwrap().clear();
    sleep_until(&world, seconds(1100)).await;

    let attempts = world.target.attempts.lock().unwrap();
    let has_failed = |a: &Attempt| matches!(a.result, Some(Err(_)));
    let failed: HashSet<_> = attempts
        .iter()
        .filter(|a| has_failed(a))
        .map(|a| &a.schedule)
        .collect();
    assert!(failed.len() > 50, "only {} events failed", failed.len());
    let retries = attempts
        .iter()
        .filter(|a| !has_failed(a) && failed.contains(&a.schedule));
    let starts: Vec<_> = retries.map(|a| a.started.since(seconds(995))).collect();
    assert_eq!(starts.len(), failed.len());
    // The leases run out after 15 seconds. The other server looks about every 5 seconds,
    // and then polls.
    let last = starts.into_iter().max().unwrap();
    assert!(last <= Duration::from_secs(22), "{last:?} after the crash");
}

/// Adding a server while there is a backlog adds its slots to the others'.
#[tokio::test(start_paused = true)]
async fn an_added_server_helps_with_a_backlog() {
    let world = World::new(1, true);
    let answer = Duration::from_secs(5);
    let tenants = ["a", "b"];
    for tenant in tenants {
        world
            .target
            .answer_times
            .lock()
            .unwrap()
            .insert(name(tenant), answer);
        create_many(&world, tenant, 3000, 1000).await;
    }
    sleep_until(&world, seconds(1000)).await;
    let started_from = |from: i64, to: i64| {
        let attempts = world.target.attempts.lock().unwrap();
        let times = attempts.iter().map(|attempt| attempt.started);
        times
            .filter(|t| (seconds(from)..seconds(to)).contains(t))
            .count()
    };
    let _first = world.start_server(large_server());
    sleep_until(&world, seconds(1060)).await;
    let _second = world.start_server(large_server());
    sleep_until(&world, seconds(1140)).await;
    // Each server has 50 slots for each tenant.
    let (alone, together) = (started_from(1020, 1060), started_from(1100, 1140));
    assert!(together * 10 > alone * 18, "{alone}, then {together}");
}

#[derive(Debug, Clone, Copy)]
enum Replacing {
    Nothing,
    /// A new server starts, and one of the old ones stops 20 seconds later.
    OneByOne,
    /// Three new servers start, and the old ones stop at the same time.
    AllAtOnce,
    /// A server crashes, and a new one starts a second later. The next one
    /// crashes 30 seconds after that.
    AfterCrashes,
}

/// How long after its time each event started, sorted, while all of three
/// servers were replaced. Each second, 60 events of different tenants are due.
async fn lateness_while(replacing: Replacing, seed: u64) -> Vec<Duration> {
    let world = World::with_target(seed, true, Duration::from_millis(200));
    for time in 1000..1200 {
        let service = world.service_without_spread();
        let mut request = test_request(seconds(time));
        request.timing = at_once(time);
        join_all((0..60).map(async |index| {
            let tenant = name(&format!("tenant-{time}-{index}"));
            let created = service.create(tenant, name("event"), request.clone(), None);
            created.await.unwrap();
        }))
        .await;
    }
    sleep_until(&world, seconds(940)).await;
    let start = || world.start_server(large_server());
    let old = [(); 3].map(|()| start());
    sleep_until(&world, seconds(1030)).await;
    let mut new = Vec::new();
    for (server, stop) in &old {
        match replacing {
            Replacing::Nothing => {}
            Replacing::OneByOne => {
                new.push(start());
                tokio::time::sleep(Duration::from_secs(20)).await;
                stop.cancel();
            }
            Replacing::AllAtOnce => {
                new.push(start());
                stop.cancel();
            }
            Replacing::AfterCrashes => {
                server.abort();
                tokio::time::sleep(Duration::from_secs(1)).await;
                new.push(start());
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
        }
    }
    sleep_until(&world, seconds(1240)).await;

    let mut first = BTreeMap::new();
    for attempt in world.target.attempts.lock().unwrap().iter() {
        let late = attempt.started.since(attempt.fire_at);
        first.entry(attempt.tenant.clone()).or_insert(late);
    }
    let mut lateness: Vec<_> = first.into_values().collect();
    lateness.sort_unstable();
    lateness
}

/// Run it with `--nocapture` to see how late the events are.
#[test]
fn few_events_are_late_while_servers_are_replaced() {
    use Replacing::*;
    // At most this many of 12,000 events start more than a second late, and
    // none starts later than this many seconds. A planned stop delays nothing.
    let expected = [
        (Nothing, 0, 1),
        (OneByOne, 0, 1),
        (AllAtOnce, 0, 1),
        (AfterCrashes, 1200, 23),
    ];
    let check = |(replacing, most, seconds), seed| {
        let lateness = block_on(lateness_while(replacing, seed));
        let more_than = |ms| {
            let limit = Duration::from_millis(ms);
            lateness.iter().filter(|late| **late > limit).count()
        };
        let (tenth, second, worst) = (
            more_than(100),
            more_than(1000),
            lateness[lateness.len() - 1],
        );
        println!(
            "{replacing:?}, seed {seed}: {tenth} over 0.1 s, {second} over 1 s, worst {worst:?}"
        );
        assert_eq!(lateness.len(), 12_000, "{replacing:?}, seed {seed}");
        assert!(
            second <= most && worst < Duration::from_secs(seconds),
            "{replacing:?}, seed {seed}"
        );
    };
    std::thread::scope(|scope| {
        for case in expected {
            for seed in 1..=3 {
                scope.spawn(move || check(case, seed));
            }
        }
    });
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
        // Fewer than the backlog of each shard, so that the quiet tenant's
        // event is on a later page.
        poll_limit: 2,
        delivery_slots: 20,
        delivery_slots_per_tenant: 1,
        delivery_slots_per_target: 1,
        ..settings()
    };
    let (_server, _) = world.start_server(one_at_a_time);
    // The event fires within the 60 seconds of its window.
    tokio::time::sleep(Duration::from_secs(60 + 60 + 5)).await;
    let attempts = world.target.attempts.lock().unwrap().clone();
    assert!(attempts.iter().any(|attempt| attempt.schedule == quick));
}

/// Some targets of a tenant never answer, and have far more events than there
/// are slots. Returns how late the 60 events for its other target start. Each event
/// has a path of its own, so nothing is paused and only the slots count.
async fn delays_beside_hanging_targets(hanging: usize, per_target: usize) -> Vec<Duration> {
    let world = World::with_target(1, true, Duration::from_millis(100));
    let service = world.service_without_spread();
    let create = async |event: String, host: &str, time: i64| {
        let mut request = test_request(seconds(time));
        request.timing = at_once(time);
        request.target.url.set_host(Some(host)).unwrap();
        request.target.url.set_path(&event);
        let created = service.create(name("acme"), name(&event), request, None);
        created.await.unwrap();
    };
    join_all((0..1000).map(async |index| {
        let host = format!("{HANGING}{}.example", index % hanging);
        create(format!("bad-{index}"), &host, 1000).await;
    }))
    .await;
    join_all((1030..1090).map(async |time| {
        create(format!("good-{time}"), "good.example", time).await;
    }))
    .await;
    sleep_until(&world, seconds(1000)).await;
    let _server = world.start_server(Settings {
        delivery_slots_per_target: per_target,
        ..large_server()
    });
    sleep_until(&world, seconds(1130)).await;

    let attempts = world.target.attempts.lock().unwrap();
    attempts
        .iter()
        .filter_map(|attempt| {
            let due_at = attempt.schedule.as_str().strip_prefix("good-")?;
            Some(attempt.started.since(seconds(due_at.parse().unwrap())))
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn hanging_targets_do_not_delay_the_other_targets_of_their_tenant() {
    // Four targets with 10 slots each leave 10 of the tenant's 50 slots.
    let delays = delays_beside_hanging_targets(4, 10).await;
    assert_eq!(delays.len(), 60);
    let longest = delays.into_iter().max().unwrap();
    assert!(longest < Duration::from_millis(200), "{longest:?}");
    // Without a limit for each target, even one of them takes all slots.
    let delays = delays_beside_hanging_targets(1, 50).await;
    assert!(delays.into_iter().max().unwrap() > Duration::from_secs(5));
}

/// Enough hanging targets can use all slots of their tenant. The others then
/// wait until slots are free, which takes one delivery timeout.
#[tokio::test(start_paused = true)]
async fn many_hanging_targets_delay_the_others_by_one_timeout() {
    let delays = delays_beside_hanging_targets(20, 10).await;
    assert_eq!(delays.len(), 60);
    let longest = delays.into_iter().max().unwrap();
    assert!(longest < Duration::from_secs(11), "{longest:?}");
}

/// With more hanging targets than slots, each target gets an equal share. The
/// 50 slots allow 50 attempts every 10 seconds, so 101 targets get a turn about
/// every 20 seconds.
#[tokio::test(start_paused = true)]
async fn more_hanging_targets_than_slots_leave_the_others_their_share() {
    let delays = delays_beside_hanging_targets(100, 10).await;
    assert!(delays.len() >= 4, "only {} events", delays.len());
}

/// How late events of many tenants start, in the order of their delays, while a
/// fifth of the events go to one host that hangs.
async fn delays_beside_a_hanging_host(per_host: usize) -> Vec<Duration> {
    let world = World::with_target(1, true, Duration::from_millis(100));
    let service = world.service_without_spread();
    for time in 1000..1040 {
        join_all((0..50).map(async |index| {
            let mut request = test_request(seconds(time));
            request.timing = at_once(time);
            let (host, kind) = match index % 5 {
                0 => (format!("{HANGING}.example"), "bad"),
                _ => (format!("good-{index}.example"), "good"),
            };
            request.target.url.set_host(Some(&host)).unwrap();
            let tenant = name(&format!("tenant-{index}-{time}"));
            let created = service.create(tenant, name(kind), request, None);
            created.await.unwrap();
        }))
        .await;
    }
    let _server = world.start_server(Settings {
        delivery_slots: 80,
        delivery_slots_per_host: per_host,
        ..large_server()
    });
    sleep_until(&world, seconds(1200)).await;
    let attempts = world.target.attempts.lock().unwrap();
    let good = attempts.iter().filter(|a| a.schedule == name("good"));
    let mut delays: Vec<_> = good.map(|a| a.started.since(a.fire_at)).collect();
    delays.sort();
    delays
}

#[tokio::test(start_paused = true)]
async fn a_popular_host_that_hangs_does_not_delay_events_for_others() {
    let delays = delays_beside_a_hanging_host(20).await;
    assert_eq!(delays.len(), 1600);
    let longest = delays.last().unwrap();
    assert!(*longest < Duration::from_millis(200), "{longest:?}");
    // Without a limit for a host, it takes all the slots.
    let delays = delays_beside_a_hanging_host(80).await;
    assert!(delays[800] > Duration::from_secs(5), "{:?}", delays[800]);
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

    let (_server, _) = world.start_server(Settings { ..settings() });
    tokio::time::sleep(Duration::from_secs(200)).await;
    assert_eq!(world.target.attempts.lock().unwrap().len(), 1);
    let schedule = service.get(&tenant, &name).await.unwrap();
    assert!(
        matches!(schedule.progress.state, State::Delivered { .. }),
        "{schedule:?}"
    );
}

/// Creates many events of one tenant and, due a second later, one of another.
/// Returns how late that one was, and how many of the others had been
/// attempted ten seconds after they were due.
async fn delay_behind_a_backlog(longest_answer: Duration) -> (Duration, usize) {
    let world = World::with_target(4, true, longest_answer);
    let start = 1000;
    create_many(&world, "noisy", 3000, start).await;
    create_many(&world, "quiet", 1, start + 1).await;
    let (_server, _) = world.start_server(large_server());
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
    let quiet = attempts.iter().find(|a| a.tenant == name("quiet"));
    let early = attempts
        .iter()
        .filter(|a| a.started < seconds(start + 10))
        .count();
    (quiet.unwrap().started.since(seconds(start + 1)), early)
}

#[tokio::test(start_paused = true)]
async fn a_backlog_does_not_delay_other_tenants_when_its_target_is_slow() {
    let (delay, _) = delay_behind_a_backlog(Duration::from_secs(9)).await;
    assert!(delay < Duration::from_secs(3), "{delay:?}");
}

/// A free slot has to be used at once. Filling the 50 slots once per poll would
/// allow about 500 attempts in ten seconds.
#[tokio::test(start_paused = true)]
async fn a_backlog_clears_quickly_when_its_target_is_fast() {
    let (delay, early) = delay_behind_a_backlog(Duration::from_millis(20)).await;
    assert!(delay < Duration::from_secs(3), "{delay:?}");
    assert!(early > 1500, "only {early} were attempted");
}

/// The rules of the recurring schedules in the simulation, with the minutes of
/// their windows.
const RULES: [(&str, u32); 5] = [
    ("rate(1 minute)", 0),
    ("rate(3 minutes)", 1),
    ("cron(* * * * ? *)", 0),
    ("cron(* * * * ? *)", 1),
    ("cron(0/2 * * * ? *)", 0),
];

/// So many that all are done before the faults end.
const UPDATES: usize = 9;

fn every(rule: &str, window_minutes: u32) -> Timing {
    Timing::Recurring(Recurrence {
        rule: rule.to_owned().try_into().unwrap(),
        start: None,
        end: None,
        window_minutes,
    })
}

/// Runs recurring schedules through a time of faults, crashes and updates, then
/// through one without, and cancels them.
///
/// The target fails a third of all attempts. With every second seed, all schedules send
/// to the same path, which is paused now and then. With the others, each has its own.
async fn simulate_recurring(seed: u64) {
    let has_pauses = seed.is_multiple_of(2);
    let world = World::new(seed, false);
    let service = world.service();
    let tenant = name("acme");
    let names: Vec<_> = (0..RULES.len()).map(|i| name(&format!("r{i}"))).collect();

    let client = async {
        for ((rule, window_minutes), schedule) in RULES.into_iter().zip(&names) {
            world.sleep_up_to(Duration::from_secs(20)).await;
            let mut request = test_request(seconds(0));
            request.timing = every(rule, window_minutes);
            if !has_pauses {
                request.target.url.set_path(schedule.as_str());
            }
            let token = Some("token".to_owned().try_into().unwrap());
            until_answered(|| {
                service.create(
                    tenant.clone(),
                    schedule.clone(),
                    request.clone(),
                    token.clone(),
                )
            })
            .await
            .unwrap();
        }
        // Every other one gets the rule of another schedule.
        for index in 0..UPDATES {
            world.sleep_up_to(Duration::from_secs(2 * 60)).await;
            let schedule = &names[index % names.len()];
            let mut request = until_answered(|| service.get(&tenant, schedule))
                .await
                .unwrap()
                .request;
            // Some are large enough to be stored apart from the schedule.
            request.target.input = format!("update {index}").repeat(1 + index % 3 * 500);
            if index % 2 == 0 {
                let (rule, window_minutes) = RULES[(index + 1) % RULES.len()];
                request.timing = every(rule, window_minutes);
            }
            let updated = until_answered(|| service.update(&tenant, schedule, request.clone()));
            assert_eq!(updated.await.unwrap().request, request, "seed {seed}");
            if index % 4 == 0 {
                // The caller changes the times again at once, while an attempt
                // from before the first update may still be in progress.
                world.sleep_up_to(Duration::from_secs(5)).await;
                let (rule, window_minutes) = RULES[(index + 2) % RULES.len()];
                request.timing = every(rule, window_minutes);
                until_answered(|| service.update(&tenant, schedule, request.clone()))
                    .await
                    .unwrap();
            }
        }
        sleep_until(&world, seconds(20 * 60)).await;
        world.store.has_recovered.store(true, Relaxed);
    };
    tokio::select! {
        biased;
        () = client => {}
        _ = join_all((0..SERVERS).map(|_| world.run_unreliable_server())) => unreachable!(),
    }
    // The select has dropped the futures, which leaves the last servers running.
    let calm = (seconds(25 * 60), seconds(40 * 60));
    let _server = world.start_server(settings());
    sleep_until(&world, calm.1.plus(Duration::from_secs(60))).await;
    for schedule in &names {
        until_answered(|| service.cancel(&tenant, schedule))
            .await
            .unwrap();
    }
    let attempts = world.target.attempts.lock().unwrap().clone();
    tokio::time::sleep(Duration::from_secs(10 * 60)).await;
    let later = world.target.attempts.lock().unwrap().len();
    // A claim just before the cancellation can still lead to an attempt.
    assert!(
        later <= attempts.len() + 1,
        "seed {seed}: runs after the end"
    );

    for schedule in &names {
        let schedule = service.get(&tenant, schedule).await.unwrap();
        let attempts: Vec<_> = attempts
            .iter()
            .filter(|attempt| attempt.schedule == schedule.name)
            .collect();
        // Events for a paused endpoint may be late, and some are left out.
        let calm = (!has_pauses).then_some(calm);
        check_runs(seed, &schedule, &attempts, calm);
    }
}

/// `calm` is a time in which every run has to start, and on time.
fn check_runs(
    seed: u64,
    schedule: &Schedule,
    attempts: &[&Attempt],
    calm: Option<(Timestamp, Timestamp)>,
) {
    let mut per_run: HashMap<&str, u32> = HashMap::new();
    for attempt in attempts {
        let context = format!("seed {seed}: {attempt:#?}");
        assert!(attempt.started >= attempt.fire_at, "early: {context}");
        // The claim was made in time. The answer to it can take a while.
        let slack = settings().claim_length - DELIVERY_TIMEOUT;
        let latest = attempt.deadline.plus(slack);
        assert!(attempt.started <= latest, "too late: {context}");
        let count = per_run.entry(attempt.event_id.as_str()).or_default();
        *count += 1;
        let allowed = schedule.request.retry.max_attempts();
        assert!(*count <= allowed, "too many: {context}");
    }
    for pair in attempts.windows(2) {
        // One without an end ran into its time limit, or its server stopped.
        let time_limit = pair[0].started.plus(DELIVERY_TIMEOUT);
        let ended = pair[0].ended.unwrap_or(time_limit);
        let context = format!("seed {seed}: {pair:#?}");
        assert!(ended <= pair[1].started, "overlapping: {context}");
        assert!(pair[0].fire_at <= pair[1].fire_at, "wrong order: {context}");
    }
    let Some(calm) = calm else {
        return;
    };
    let Timing::Recurring(recurrence) = &schedule.request.timing else {
        panic!("it is recurring");
    };
    let next = |time| recurrence.next_after(time, schedule.timing_since, &schedule.request.zone);
    let runs = std::iter::successors(next(calm.0), |time| next(*time));
    for time in runs.take_while(|time| *time < calm.1) {
        let id = format!("{}-{}", schedule.id, time.as_millis());
        let first = attempts
            .iter()
            .find(|attempt| attempt.event_id.as_str() == id);
        let Some(first) = first else {
            panic!("seed {seed}: {id} of {} never ran", schedule.name);
        };
        // The last attempt of the run before it can take up to its time limit.
        assert_eq!(
            first.input, schedule.request.target.input,
            "seed {seed}: {id}"
        );
        let delay = first.started.since(first.fire_at);
        assert!(delay <= Duration::from_secs(12), "seed {seed}: {delay:?}");
    }
}

#[test]
fn recurring_schedules_run_every_time_despite_faults() {
    check_seeds(|seed| block_on(simulate_recurring(seed)));
}

#[tokio::test(start_paused = true)]
async fn runs_that_an_outage_leaves_out_are_counted() {
    let world = World::new(5, true);
    let mut request = test_request(seconds(0));
    request.timing = Timing::Recurring(Recurrence {
        rule: "rate(1 minute)".to_owned().try_into().unwrap(),
        start: Some(seconds(60)),
        end: None,
        window_minutes: 0,
    });
    world
        .service_without_spread()
        .create(name("acme"), name("minutely"), request, None)
        .await
        .unwrap();
    // The run at 60 expires, the one at 600 is made up for, and nobody
    // attempts the eight in between.
    sleep_until(&world, seconds(630)).await;
    let _server = world.start_server(settings());
    sleep_until(&world, seconds(730)).await;
    let text = world.metrics.render().unwrap();
    for line in [
        r#"cron_runs_left_out_total{reason="behind"} 8"#,
        "cron_attempts_total{outcome=\"expired\"} 1",
        "cron_attempts_total{outcome=\"delivered\"} 3",
    ] {
        assert!(text.contains(line), "{line} is not in {text}");
    }
    // The list of failures has the one that expired as well.
    assert_eq!(list_failed(&world.service()).await, [name("minutely")]);
    let schedule = world.service().get(&name("acme"), &name("minutely")).await;
    let failure = schedule.unwrap().latest_failure().unwrap();
    assert!(failure.is_missed());
    assert_eq!((failure.missed_runs, failure.time), (9, seconds(540)));
}

#[tokio::test(start_paused = true)]
async fn a_one_time_event_that_an_outage_prevented_is_in_the_list_of_failures() {
    let world = World::new(5, true);
    let service = world.service();
    for (schedule, max_age_seconds) in [("lost", 60), ("late", 3600)] {
        let mut request = test_request(seconds(60));
        request.retry.max_age_seconds = max_age_seconds;
        let created = service.create(name("acme"), name(schedule), request, None);
        created.await.unwrap();
    }
    sleep_until(&world, seconds(600)).await;
    let _server = world.start_server(settings());
    sleep_until(&world, seconds(660)).await;
    assert_eq!(list_failed(&service).await, [name("lost")]);
    let lost = service.get(&name("acme"), &name("lost")).await.unwrap();
    assert!(lost.latest_failure().unwrap().is_missed());
    let late = service.get(&name("acme"), &name("late")).await.unwrap();
    assert_eq!(late.latest_failure(), None);
}

/// Starts a schedule that runs every minute and takes nine seconds to deliver,
/// and waits until its first attempt is under way.
async fn in_the_middle_of_a_run() -> (World, Schedule) {
    let world = World::new(6, true);
    let tenant = name("acme");
    world
        .target
        .answer_times
        .lock()
        .unwrap()
        .insert(tenant.clone(), Duration::from_secs(9));
    let mut request = test_request(seconds(0));
    request.timing = every("cron(* * * * ? *)", 0);
    let created = world
        .service()
        .create(tenant, name("a"), request, None)
        .await
        .unwrap();
    let (_server, _) = world.start_server(settings());
    // The first run is at 0.
    sleep_until(&world, seconds(4)).await;
    assert_eq!(world.target.attempts.lock().unwrap().len(), 1);
    (world, created)
}

#[tokio::test(start_paused = true)]
async fn an_update_does_not_lose_the_outcome_of_the_attempt_in_progress() {
    let (world, created) = in_the_middle_of_a_run().await;
    let mut request = created.request.clone();
    request.target.input = "new".to_owned();
    let service = world.service();
    let updated = service.update(&created.tenant, &created.name, request);
    let state = updated.await.unwrap().progress.state;
    assert!(matches!(state, State::Delivering { .. }), "{state:?}");

    sleep_until(&world, seconds(65)).await;
    let attempts = world.target.attempts.lock().unwrap().clone();
    let inputs: Vec<_> = attempts.iter().map(|a| a.input.as_str()).collect();
    assert_eq!(inputs, [created.request.target.input.as_str(), "new"]);
    assert_eq!(attempts[1].fire_at, seconds(60));
    let schedule = service.get(&created.tenant, &created.name).await.unwrap();
    let last = schedule.progress.run.unwrap().last.unwrap();
    assert_eq!((last.time, last.error), (seconds(0), None));
}

#[tokio::test(start_paused = true)]
async fn a_new_timing_does_not_overlap_with_the_attempt_in_progress() {
    let (world, created) = in_the_middle_of_a_run().await;
    let mut request = created.request.clone();
    // Its first run is now.
    request.timing = every("rate(1 hour)", 0);
    let service = world.service();
    let updated = service.update(&created.tenant, &created.name, request);
    let updated = updated.await.unwrap();
    sleep_until(&world, seconds(5 * 60)).await;
    let attempts = world.target.attempts.lock().unwrap().clone();
    assert_eq!(attempts.len(), 2, "{attempts:#?}");
    assert!(attempts[1].started >= attempts[0].claimed_until);
    assert_eq!(attempts[1].event_id, updated.event_id());
    // The new run had to wait, but the service was not late. The first one was,
    // because the index takes three seconds to list it.
    let metrics = world.metrics.render().unwrap();
    let on_time = r#"cron_lateness_seconds_bucket{le="5"} 2"#;
    assert!(metrics.contains(on_time), "{metrics}");
}

#[tokio::test(start_paused = true)]
async fn a_second_new_timing_does_not_overlap_with_the_attempt_in_progress() {
    let (world, created) = in_the_middle_of_a_run().await;
    let mut request = created.request.clone();
    let service = world.service();
    // The first run of each is now.
    for rule in ["rate(1 hour)", "rate(2 hours)"] {
        request.timing = every(rule, 0);
        let updated = service.update(&created.tenant, &created.name, request.clone());
        updated.await.unwrap();
    }
    sleep_until(&world, seconds(5 * 60)).await;
    let attempts = world.target.attempts.lock().unwrap().clone();
    assert_eq!(attempts.len(), 2, "{attempts:#?}");
    assert!(attempts[1].started >= attempts[0].claimed_until);
}

#[tokio::test(start_paused = true)]
async fn a_new_timing_does_not_lose_the_outcome_of_the_attempt_in_progress() {
    let (world, created) = in_the_middle_of_a_run().await;
    let mut request = created.request.clone();
    let service = world.service();
    // The first run of each comes long after the attempt has ended.
    for rule in ["cron(0 * * * ? *)", "cron(30 * * * ? *)"] {
        request.timing = every(rule, 0);
        let updated = service.update(&created.tenant, &created.name, request.clone());
        let run = updated.await.unwrap().progress.run.unwrap();
        assert_eq!(run.last, None);
    }
    sleep_until(&world, seconds(20)).await;
    let schedule = service.get(&created.tenant, &created.name).await.unwrap();
    let run = schedule.progress.run.unwrap();
    assert_eq!(run.time, seconds(30 * 60));
    let last = run.last.unwrap();
    assert_eq!(
        (last.time, last.attempts, last.error),
        (seconds(0), 1, None)
    );
}

/// A receiver that ignores repeats would otherwise lose the first run.
#[tokio::test(start_paused = true)]
async fn a_new_timing_within_the_same_second_starts_another_run() {
    let world = World::new(7, true);
    let (tenant, name) = (name("acme"), name("a"));
    let mut request = test_request(seconds(0));
    request.timing = every("rate(1 day)", 0);
    let service = world.service();
    let created = service.create(tenant.clone(), name.clone(), request.clone(), None);
    let first = created.await.unwrap();
    tokio::time::sleep(Duration::from_millis(5)).await;
    request.timing = every("rate(2 days)", 0);
    let second = service.update(&tenant, &name, request).await.unwrap();
    assert_eq!(first.fire_at().as_seconds(), second.fire_at().as_seconds());
    assert_ne!(first.event_id(), second.event_id());
}

/// The due index lists the schedule with the same time before and after the
/// update, so nobody must take the entry for one that is out of date.
#[tokio::test(start_paused = true)]
async fn an_update_at_the_moment_of_the_claim_does_not_delay_the_event() {
    for seed in 0..50 {
        let world = World::new(seed, true);
        let (tenant, name) = (name("acme"), name("a"));
        let mut request = test_request(seconds(0));
        request.timing = at_once(60);
        let service = world.service_without_spread();
        service
            .create(tenant.clone(), name.clone(), request.clone(), None)
            .await
            .unwrap();
        sleep_until(&world, seconds(50)).await;
        let (server, _) = world.start_server(settings());
        sleep_until(&world, seconds(60)).await;
        world.sleep_up_to(Duration::from_millis(60)).await;
        request.target.input = "new".to_owned();
        #[expect(
            clippy::let_underscore_must_use,
            reason = "it is refused if it comes too late"
        )]
        let _ = service.update(&tenant, &name, request).await;
        sleep_until(&world, seconds(64)).await;
        let attempts = world.target.attempts.lock().unwrap().len();
        assert_eq!(attempts, 1, "seed {seed}");
        server.abort();
    }
}
