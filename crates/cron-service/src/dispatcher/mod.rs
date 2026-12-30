//! Finds due schedules and delivers them.
//!
//! Any number of servers can run this against the same table:
//!
//! 1. The servers divide the shards of the due index evenly, by means of leases,
//!    and each polls only its own, see [`ShardLeases`]. This saves duplicate
//!    polling, and nothing depends on it for correctness: for a few seconds
//!    after a shard has moved, two servers poll it.
//! 2. Before calling a target, a server claims the schedule with a
//!    compare-and-swap, so of all the servers that found it, one goes ahead.
//! 3. The claim has a time limit. If the server disappears, the schedule comes
//!    due again and the next poll finds it, exactly as if it were new.
//!
//! A server keeps what it found in memory and starts the next schedule whenever
//! it has room. Tenants take turns, and each tenant and each of its targets has
//! a limit, see [`Backlog`]. Polls
//! read on through the index, past schedules that have to wait, so what waits
//! hides nothing and never has to be written to.
//!
//! Polls also find what is due soon. The server then starts it at the right
//! moment, and not when the next poll happens to come.
//!
//! An event can be delivered more than once, for example if a server stops
//! after the target answered and before the outcome was stored.

mod backlog;
mod shards;
#[cfg(test)]
mod simulation;
mod slots;
mod worker;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use kv::Cursor;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::clock::Clock;
use crate::delivery::Deliver;
use crate::domain::Timestamp;
use crate::metrics::{Metrics, PollResult};
use crate::random::Random;
use crate::repository::{LeaseRepository, ScheduleRepository};

use backlog::Backlog;
use shards::ShardLeases;
use worker::Worker;

/// How much sooner than usual the next poll comes while there is more to find
/// than the last one returned.
const CATCH_UP_FACTOR: u32 = 10;

/// How far ahead polls look, in poll intervals. One interval is not enough,
/// because polls vary in timing and take a while, and an index can lag.
const LOOK_AHEAD: u32 = 2;

/// Every limit is fixed by configuration. None of them adapts to what the
/// dispatcher observes, so its worst-case load on the store is known.
#[derive(Debug, Clone)]
pub struct Settings {
    pub poll_interval: Duration,
    /// The most schedules one poll of one shard returns.
    pub poll_limit: usize,
    /// The most deliveries this server makes at once.
    pub max_in_flight: usize,
    /// The most deliveries this server makes at once for one tenant, so that
    /// a tenant whose target is slow cannot use up all of `max_in_flight`.
    pub max_in_flight_per_tenant: usize,
    /// The most deliveries this server makes at once to one host for one
    /// tenant, so that a slow target leaves room for the tenant's others.
    pub max_in_flight_per_target: usize,
    pub delivery_timeout: Duration,
    /// How long a claim lasts. It has to cover the delivery and the store calls
    /// before and after it.
    pub claim_length: Duration,
    pub lease_length: Duration,
    /// How long deliveries may take to finish when the service is stopping.
    pub drain_timeout: Duration,
}

/// What the dispatcher works with.
pub struct Dependencies {
    pub schedules: Arc<ScheduleRepository>,
    pub leases: LeaseRepository,
    pub target: Arc<dyn Deliver>,
    pub clock: Arc<dyn Clock>,
    pub random: Arc<Random>,
    pub metrics: Metrics,
}

/// How far the polls of one shard have got. They go through it page by page,
/// and start again at the front once they have reached the end of what they
/// look for.
#[derive(Default)]
struct Position {
    /// Where the next poll starts, or `None` for the front.
    next: Option<Cursor>,
    /// When the schedule at the front was due, as of the last poll there.
    front: Option<Timestamp>,
}

pub struct Dispatcher {
    settings: Settings,
    schedules: Arc<ScheduleRepository>,
    shards: ShardLeases,
    worker: Arc<Worker>,
    backlog: Backlog,
    positions: BTreeMap<u32, Position>,
    delivery_slots: Arc<Semaphore>,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
    metrics: Metrics,
}

impl Dispatcher {
    pub fn new(settings: Settings, dependencies: Dependencies) -> Self {
        let Dependencies {
            schedules,
            leases,
            target,
            clock,
            random,
            metrics,
        } = dependencies;
        let shards = ShardLeases::new(leases, settings.lease_length, clock.clone(), random.clone());
        let worker = Arc::new(Worker {
            schedules: schedules.clone(),
            target,
            clock: clock.clone(),
            random: random.clone(),
            metrics: metrics.clone(),
            delivery_timeout: settings.delivery_timeout,
            claim_length: settings.claim_length,
            failure_pause: settings.poll_interval,
        });
        Self {
            backlog: Backlog::new(
                settings.max_in_flight_per_tenant,
                settings.max_in_flight_per_target,
            ),
            positions: BTreeMap::new(),
            delivery_slots: Arc::new(Semaphore::new(settings.max_in_flight)),
            settings,
            schedules,
            shards,
            worker,
            clock,
            random,
            metrics,
        }
    }

    /// Runs until `stop` is cancelled. Dropping the returned future stops the
    /// server and its deliveries on the spot, which loses nothing.
    pub async fn run(mut self, stop: CancellationToken) {
        // Dropping the set aborts its tasks.
        let mut tasks = JoinSet::new();
        while !stop.is_cancelled() {
            self.shards.refresh_if_due().await;
            self.metrics
                .shards_held
                .set(self.shards.held().len() as i64);
            if stop.is_cancelled() {
                break;
            }
            let poll_failed = self.poll().await;
            self.work_until_next_poll(poll_failed, &mut tasks, &stop)
                .await;
        }

        // Another server can take the shards while this one finishes.
        self.shards.release().await;
        let drain = async {
            while let Some(result) = tasks.join_next().await {
                log_panic(result);
            }
        };
        if tokio::time::timeout(self.settings.drain_timeout, drain)
            .await
            .is_err()
        {
            tracing::warn!("stopped before all deliveries finished; they will be repeated");
        }
    }

    /// Makes one query per shard, whether or not anything is due. Returns
    /// whether any of them failed.
    async fn poll(&mut self) -> bool {
        let shards = self.shards.held();
        self.positions.retain(|shard, _| shards.contains(shard));
        self.backlog.prepare_for_poll();
        let now = self.clock.now();
        let look_ahead = now.plus(self.settings.poll_interval * LOOK_AHEAD);
        let queries = shards.iter().map(|shard| {
            let cursor = self.positions.get(shard).and_then(|p| p.next.clone());
            self.schedules
                .find_due(*shard, look_ahead, self.settings.poll_limit, cursor)
        });
        let results = join_all(queries).await;

        let mut failed = false;
        for (shard, result) in shards.into_iter().zip(results) {
            let position = self.positions.entry(shard).or_default();
            match result {
                Ok(page) => {
                    self.metrics.poll(PollResult::Ok);
                    if position.next.is_none() {
                        position.front = page.schedules.first().map(|due| due.due_at);
                    }
                    position.next = page.next;
                    self.backlog.add(page.schedules);
                }
                Err(error) => {
                    failed = true;
                    self.metrics.poll(PollResult::Error);
                    tracing::warn!(shard, %error, "could not poll a shard");
                }
            }
        }
        // If a poll fails, what it found last time keeps getting older.
        let oldest = self.positions.values().filter_map(|p| p.front).min();
        let age = oldest.map_or(Duration::ZERO, |due_at| now.since(due_at));
        self.metrics.oldest_due(age);
        failed
    }

    /// Starts tasks as schedules come due and room becomes free, until it is
    /// time to poll again.
    ///
    /// The next poll comes sooner if there is more to find. Whether the work on
    /// what was found succeeds makes no difference, so failures never lead to
    /// more polls. A failed poll is not repeated sooner either.
    async fn work_until_next_poll(
        &mut self,
        poll_failed: bool,
        tasks: &mut JoinSet<()>,
        stop: &CancellationToken,
    ) {
        let pause = self.random.around(self.settings.poll_interval);
        let usual = Instant::now() + pause;
        let sooner = Instant::now() + pause / CATCH_UP_FACTOR;
        let is_between_pages = self.positions.values().any(|p| p.next.is_some());
        // This is the only place that starts work, so nothing starts once the
        // server has been told to stop.
        while !stop.is_cancelled() {
            let now = self.clock.now();
            self.start_tasks(now, tasks);
            let next_due = self
                .backlog
                .next_due(now)
                .map_or(usual, |due_at| Instant::now() + due_at.since(now));
            let more_to_find = is_between_pages || self.backlog.has_run_dry();
            let next_poll = if more_to_find && !poll_failed {
                sooner
            } else {
                usual
            };
            tokio::select! {
                biased;
                () = stop.cancelled() => {}
                () = tokio::time::sleep_until(next_poll) => return,
                () = tokio::time::sleep_until(next_due) => {}
                Some(result) = tasks.join_next() => log_panic(result),
            }
        }
    }

    fn start_tasks(&mut self, now: Timestamp, tasks: &mut JoinSet<()>) {
        while let Ok(slot) = self.delivery_slots.clone().try_acquire_owned()
            && let Some(started) = self.backlog.next_to_deliver(now)
        {
            let worker = self.worker.clone();
            tasks.spawn(async move {
                let _slot = slot;
                worker.handle(started).await;
            });
        }
    }
}

fn log_panic(result: Result<(), tokio::task::JoinError>) {
    if let Err(error) = result {
        tracing::error!(%error, "a delivery task failed; its schedule will come due again");
    }
}
