//! Finds due schedules and delivers them.
//!
//! Any number of workers can run this against the same table:
//!
//! 1. Each worker leases some shards of the due index and polls only those.
//!    This saves duplicate polling and nothing depends on it for correctness.
//! 2. Before calling a target, a worker claims the schedule with a
//!    compare-and-swap, so of all the workers that found it, one goes ahead.
//! 3. The claim has a time limit. If the worker disappears, the schedule comes
//!    due again and the next poll finds it, exactly as if it were new.
//!
//! A worker keeps what it found in memory and starts the next schedule whenever
//! it has room. Tenants take turns and each has a limit, see [`Backlog`].
//!
//! An event can be delivered more than once, for example if a worker stops
//! after the target answered and before the outcome was stored.

mod backlog;
mod shards;
#[cfg(test)]
mod simulation;
mod tenants;
mod worker;

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::clock::Clock;
use crate::delivery::Deliver;
use crate::metrics::Metrics;
use crate::random::Random;
use crate::repository::{LeaseRepository, ScheduleRepository};

use backlog::Backlog;
use shards::ShardLeases;
use worker::Worker;

/// How much sooner than usual the next poll may come when the last one found
/// more than it could return.
const CATCH_UP_FACTOR: u32 = 10;

/// Every limit is fixed by configuration. None of them adapts to what the
/// dispatcher observes, so its worst-case load on the store is known.
#[derive(Debug, Clone)]
pub struct Settings {
    pub poll_interval: Duration,
    /// The most schedules one poll of one shard returns.
    pub poll_limit: usize,
    /// The most deliveries this worker makes at once. The same number of
    /// schedules can be postponed at once.
    pub max_in_flight: usize,
    /// The most deliveries this worker makes at once for one tenant, so that
    /// a tenant whose target is slow cannot use up all of `max_in_flight`.
    pub max_in_flight_per_tenant: usize,
    pub delivery_timeout: Duration,
    /// How long a claim lasts. It has to cover the delivery and the store calls
    /// before and after it.
    pub claim_length: Duration,
    pub max_shards: usize,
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

pub struct Dispatcher {
    settings: Settings,
    schedules: Arc<ScheduleRepository>,
    shards: ShardLeases,
    worker: Arc<Worker>,
    backlog: Backlog,
    delivery_slots: Arc<Semaphore>,
    postpone_slots: Arc<Semaphore>,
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
        let shards = ShardLeases::new(
            leases,
            settings.max_shards,
            settings.lease_length,
            clock.clone(),
            random.clone(),
        );
        let worker = Arc::new(Worker {
            schedules: schedules.clone(),
            target,
            clock: clock.clone(),
            random: random.clone(),
            metrics: metrics.clone(),
            delivery_timeout: settings.delivery_timeout,
            claim_length: settings.claim_length,
        });
        Self {
            backlog: Backlog::new(settings.max_in_flight_per_tenant),
            delivery_slots: Arc::new(Semaphore::new(settings.max_in_flight)),
            postpone_slots: Arc::new(Semaphore::new(settings.max_in_flight)),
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
    /// worker and its deliveries on the spot, which loses nothing.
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
            self.poll().await;
            self.work_until_next_poll(&mut tasks, &stop).await;
        }

        // Another worker can take the shards while this one finishes.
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

    /// Makes one query per shard, whether or not anything is due.
    async fn poll(&mut self) {
        let mut shards = self.shards.held();
        // With too little capacity for everything that is due, the shards
        // that come first get it. Shuffling gives each shard its turn.
        self.random.shuffle(&mut shards);
        let now = self.clock.now();
        let queries = shards.iter().map(|shard| {
            self.schedules
                .find_due(*shard, now, self.settings.poll_limit)
        });
        let results = join_all(queries).await;

        let mut pages = Vec::new();
        for (shard, result) in shards.iter().zip(results) {
            match result {
                Ok(page) => {
                    self.metrics.poll("ok");
                    pages.push(page);
                }
                Err(error) => {
                    self.metrics.poll("error");
                    tracing::warn!(shard, %error, "could not poll a shard");
                }
            }
        }
        let oldest = pages
            .iter()
            .filter_map(|page| page.schedules.first())
            .map(|due| now.since(due.due_at))
            .max();
        self.metrics.oldest_due(oldest.unwrap_or_default());
        self.backlog.replace(pages);
    }

    /// Starts tasks as room becomes free, until it is time to poll again.
    async fn work_until_next_poll(&mut self, tasks: &mut JoinSet<()>, stop: &CancellationToken) {
        let pause = self.random.around(self.settings.poll_interval);
        let usual = Instant::now() + pause;
        let catch_up = Instant::now() + pause / CATCH_UP_FACTOR;
        loop {
            self.start_tasks(tasks);
            let next_poll = if self.backlog.needs_poll() {
                catch_up
            } else {
                usual
            };
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                () = tokio::time::sleep_until(next_poll) => return,
                Some(result) = tasks.join_next() => log_panic(result),
            }
        }
    }

    fn start_tasks(&mut self, tasks: &mut JoinSet<()>) {
        while let Ok(slot) = self.delivery_slots.clone().try_acquire_owned()
            && let Some(started) = self.backlog.next_to_deliver()
        {
            let worker = self.worker.clone();
            tasks.spawn(async move {
                let _slot = slot;
                worker.handle(started).await;
            });
        }
        while let Ok(slot) = self.postpone_slots.clone().try_acquire_owned()
            && let Some(started) = self.backlog.next_to_postpone()
        {
            let worker = self.worker.clone();
            tasks.spawn(async move {
                let _slot = slot;
                worker.postpone(started).await;
            });
        }
    }
}

fn log_panic(result: Result<(), tokio::task::JoinError>) {
    if let Err(error) = result {
        tracing::error!(%error, "a delivery task failed; its schedule will come due again");
    }
}
