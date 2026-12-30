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
//! it has room. Tenants take turns, and each tenant, each of its targets and each
//! host has a limit, see [`Backlog`]. Polls read on through the index, past schedules
//! that have to wait, so what waits hides nothing and never has to be written
//! to.
//!
//! Polls also find what is due soon. The server then starts it at the right
//! moment, and not when the next poll happens to come. Starting it waits for
//! no poll and no lease, so it is on time even if the store is slow just then.
//!
//! An event can be delivered more than once, for example if a server stops
//! after the target answered and before the outcome was stored.

mod backlog;
mod polls;
mod shards;
#[cfg(test)]
mod simulation;
mod worker;

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::clock::Clock;
use crate::delivery::Deliver;
use crate::metrics::Metrics;
use crate::random::Random;
use crate::repository::{LeaseRepository, ScheduleRepository};

use backlog::Backlog;
use polls::Polls;
use shards::{HeldShards, ShardLeases};
use worker::Worker;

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
    /// The most deliveries this server makes at once to one host for all tenants
    /// together, so that a popular host that is down leaves room for others.
    pub max_in_flight_per_host: usize,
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

pub struct Dispatcher {
    settings: Settings,
    leases: ShardLeases,
    polls: Polls,
    worker: Arc<Worker>,
    backlog: Backlog,
    delivery_slots: Arc<Semaphore>,
    clock: Arc<dyn Clock>,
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
        let worker = Arc::new(Worker {
            schedules: schedules.clone(),
            target,
            clock: clock.clone(),
            random: random.clone(),
            metrics: metrics.clone(),
            delivery_timeout: settings.delivery_timeout,
            claim_length: settings.claim_length,
            failure_pause: settings.poll_interval,
            slots_freed: Arc::new(Notify::new()),
        });
        Self {
            leases: ShardLeases::new(leases, settings.lease_length, clock.clone(), random.clone()),
            polls: Polls::new(
                schedules,
                settings.poll_interval,
                settings.poll_limit,
                clock.clone(),
                random,
                metrics.clone(),
            ),
            worker,
            backlog: Backlog::new(
                settings.max_in_flight_per_tenant,
                settings.max_in_flight_per_target,
                settings.max_in_flight_per_host,
            ),
            delivery_slots: Arc::new(Semaphore::new(settings.max_in_flight)),
            settings,
            clock,
            metrics,
        }
    }

    /// Runs until `stop` is cancelled. Dropping the returned future stops the
    /// server and its deliveries on the spot, which loses nothing.
    pub async fn run(self, stop: CancellationToken) {
        let Self {
            settings,
            leases,
            mut polls,
            worker,
            mut backlog,
            delivery_slots,
            clock,
            metrics,
        } = self;
        let (held_sender, mut held_leases) = watch::channel(HeldShards::default());

        let work = async {
            // Dropping the set aborts its tasks.
            let mut tasks = JoinSet::new();
            // Everything that calls the store or a target runs beside this loop,
            // so nothing slow can keep a due event from starting.
            while !stop.is_cancelled() {
                let now = clock.now();
                let held = held_leases.borrow_and_update().at(now);
                metrics.shards_held.set(held.len() as i64);
                polls.start_due(&held, &mut backlog);
                // This is the only place that starts deliveries, so none starts
                // once the server has been told to stop.
                while let Ok(server_slot) = delivery_slots.clone().try_acquire_owned()
                    && let Some(started) = backlog.next_to_deliver(now)
                {
                    let worker = worker.clone();
                    tasks.spawn(async move { worker.handle(started, server_slot).await });
                }

                metrics.waiting.set(backlog.len() as i64);

                // With no slot free, only the end of a delivery can start the
                // next one. Not looking then matters when many tenants wait.
                let next_due = (delivery_slots.available_permits() > 0)
                    .then(|| backlog.next_due(now))
                    .flatten()
                    .map(|due_at| Instant::now() + due_at.since(now));
                let next_poll = polls.next_start(&backlog);
                let wake = next_due.into_iter().chain(next_poll).min();
                tokio::select! {
                    biased;
                    () = stop.cancelled() => {}
                    Ok(()) = held_leases.changed() => {}
                    Some(found) = polls.next_finished() => backlog.add(found),
                    () = sleep_until(wake) => {}
                    // This can be later than the end of the delivery.
                    () = worker.slots_freed.notified() => {}
                    Some(result) = tasks.join_next() => log_panic(result),
                }
                // One turn for all that have ended, because a turn can take
                // long when many tenants wait.
                while let Some(result) = tasks.try_join_next() {
                    log_panic(result);
                }
            }

            let drain = async {
                while let Some(result) = tasks.join_next().await {
                    log_panic(result);
                }
            };
            if tokio::time::timeout(settings.drain_timeout, drain)
                .await
                .is_err()
            {
                tracing::warn!("stopped before all deliveries finished; they will be repeated");
            }
        };
        // The leases are given up while the last deliveries finish, so another
        // server can take the shards at once.
        join(leases.run(held_sender, &stop), work).await;
    }
}

/// Waits for ever if there is no time.
async fn sleep_until(time: Option<Instant>) {
    match time {
        Some(time) => tokio::time::sleep_until(time).await,
        None => std::future::pending().await,
    }
}

fn log_panic(result: Result<(), tokio::task::JoinError>) {
    if let Err(error) = result {
        tracing::error!(%error, "a delivery task failed; its schedule will come due again");
    }
}
