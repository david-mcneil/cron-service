//! Finds the schedules that are due and delivers their events.
//!
//! This is the half of the service that works without being asked. The API is
//! the other half, and the two meet only in the table. The due index of the
//! table lists schedules by the time at which a server has to look at them
//! next. It is split into parts, called shards, so that servers can share the
//! work.
//!
//! Any number of servers can run this against the same table:
//!
//! 1. The servers divide the shards evenly, by means of leases, and each polls
//!    only its own, see [`ShardLeases`]. This saves duplicate polling, and
//!    nothing depends on it for correctness: for a few seconds after a shard has
//!    moved, two servers poll it.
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

mod attempts;
mod backlog;
mod daily_runs;
#[cfg(test)]
mod every_sequence;
mod polls;
mod shards;
#[cfg(test)]
mod simulation;

use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join;
use serde::Deserialize;
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::clock::Clock;
use crate::delivery::Deliver;
#[cfg(feature = "try-it")]
use crate::domain::ServerId;
use crate::failure_messages::{Covered, FailureMessages};
use crate::metrics::Metrics;
use crate::random::Random;
use crate::settings::{milliseconds, require, require_at_most, require_positive};
#[cfg(feature = "try-it")]
use crate::storage::DueTarget;
use crate::storage::{LeaseStorage, MessageSettingStorage, ScheduleStorage};

use attempts::Attempts;
use backlog::{Backlog, Limits};
use daily_runs::DailyRuns;
use polls::Polls;
use shards::{HeldShards, ShardLeases};

/// Each delivery may need a thread, see [`Settings::blocking_threads`].
const MOST_DELIVERY_SLOTS: usize = 10_000;

/// Every limit is fixed by configuration. None of them adapts to what the
/// dispatcher observes, so its worst-case load on the store is known. Only an
/// endpoint that keeps failing gets less than they allow, see [`backlog`].
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    #[serde(rename = "poll_interval_ms", deserialize_with = "milliseconds")]
    pub poll_interval: Duration,
    /// The most schedules one poll of one shard returns.
    pub poll_limit: usize,
    /// The most deliveries this server makes at once.
    pub delivery_slots: usize,
    /// The most deliveries this server makes at once for one tenant, so that
    /// a tenant whose target is slow cannot use up all of them.
    pub delivery_slots_per_tenant: usize,
    /// The most deliveries this server makes at once to one host for one
    /// tenant, so that a slow target leaves room for the tenant's others.
    pub delivery_slots_per_target: usize,
    /// The most deliveries this server makes at once to one host for all tenants
    /// together, so that a popular host that is down leaves room for others.
    pub delivery_slots_per_host: usize,
    /// The most events that this server keeps in memory until they can start.
    pub backlog_limit: usize,
    /// How long a claim lasts. It has to cover the delivery and the store calls
    /// before and after it.
    #[serde(rename = "claim_ms", deserialize_with = "milliseconds")]
    pub claim_length: Duration,
    #[serde(rename = "lease_ms", deserialize_with = "milliseconds")]
    pub lease_length: Duration,
    /// How long deliveries may take to finish when the service is stopping, once
    /// the other servers have taken over its shards.
    #[serde(rename = "drain_timeout_ms", deserialize_with = "milliseconds")]
    pub drain_timeout: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(1),
            poll_limit: 500,
            delivery_slots: 10_000,
            delivery_slots_per_tenant: 50,
            delivery_slots_per_target: 10,
            delivery_slots_per_host: 2500,
            backlog_limit: 100_000,
            claim_length: Duration::from_secs(30),
            lease_length: Duration::from_secs(15),
            drain_timeout: Duration::from_secs(15),
        }
    }
}

impl Settings {
    /// Checks the rules between these settings. Those that involve other parts
    /// of the configuration are checked there.
    pub fn check(&self) -> Result<(), String> {
        let (all, tenant) = (self.delivery_slots, self.delivery_slots_per_tenant);
        let (target, host) = (self.delivery_slots_per_target, self.delivery_slots_per_host);
        require_positive(&[
            ("dispatcher.poll_interval_ms", !self.poll_interval.is_zero()),
            ("dispatcher.lease_ms", !self.lease_length.is_zero()),
            ("dispatcher.delivery_slots", all > 0),
            ("dispatcher.delivery_slots_per_tenant", tenant > 0),
            ("dispatcher.delivery_slots_per_target", target > 0),
            ("dispatcher.delivery_slots_per_host", host > 0),
        ])?;
        require_at_most("dispatcher.delivery_slots", all, MOST_DELIVERY_SLOTS)?;
        require((1..=1000).contains(&self.poll_limit), || {
            "dispatcher.poll_limit must be between 1 and 1000".to_owned()
        })?;
        // Otherwise one tenant with a slow target could take every slot, and
        // hold up all the others.
        require(tenant < all, || {
            "dispatcher.delivery_slots_per_tenant must be less than \
             dispatcher.delivery_slots, so that one tenant cannot use all of them"
                .to_owned()
        })?;
        // Equal limits are fine for tenants that have one target each.
        require(target <= tenant, || {
            "dispatcher.delivery_slots_per_target must not be greater than \
             dispatcher.delivery_slots_per_tenant"
                .to_owned()
        })?;
        require(target <= host, || {
            "dispatcher.delivery_slots_per_target must not be greater than \
             dispatcher.delivery_slots_per_host"
                .to_owned()
        })?;
        // Many tenants can use the same host.
        require(host < all, || {
            "dispatcher.delivery_slots_per_host must be less than \
             dispatcher.delivery_slots, so that a host that is down cannot use all of them"
                .to_owned()
        })?;
        // Otherwise a server could not fill its slots with what it has found.
        require(self.backlog_limit >= all, || {
            "dispatcher.backlog_limit must not be less than dispatcher.delivery_slots".to_owned()
        })
    }

    /// How many threads the deliveries need for blocking calls, which are
    /// lookups of host names. Each delivery makes one at most, so with this many
    /// no delivery ever waits for a lookup of another.
    pub fn blocking_threads(&self) -> usize {
        self.delivery_slots
    }
}

/// What the dispatcher works with.
pub struct Dependencies {
    pub schedules: Arc<ScheduleStorage>,
    pub leases: LeaseStorage,
    pub message_settings: MessageSettingStorage,
    pub target: Arc<dyn Deliver>,
    /// How long `target` may take for one delivery.
    pub delivery_timeout: Duration,
    pub clock: Arc<dyn Clock>,
    pub random: Arc<Random>,
    pub metrics: Metrics,
}

pub struct Dispatcher {
    settings: Settings,
    leases: ShardLeases,
    /// The shards that `leases` has at the moment.
    held: watch::Sender<HeldShards>,
    polls: Polls,
    attempts: Arc<Attempts>,
    backlog: Backlog,
    delivery_slots: Arc<Semaphore>,
    clock: Arc<dyn Clock>,
    metrics: Metrics,
    /// For the try-it page, which shows them.
    #[cfg(feature = "try-it")]
    paused_targets: watch::Sender<Vec<DueTarget>>,
}

impl Dispatcher {
    pub fn new(settings: Settings, dependencies: Dependencies) -> Self {
        let Dependencies {
            schedules,
            leases,
            message_settings,
            target,
            delivery_timeout,
            clock,
            random,
            metrics,
        } = dependencies;
        let messages = FailureMessages {
            settings: message_settings,
            schedules: schedules.clone(),
            target: target.clone(),
            delivery_timeout,
            claim_length: settings.claim_length,
            clock: clock.clone(),
            random: random.clone(),
            metrics: metrics.clone(),
            covered: Covered::default(),
        };
        let held = watch::Sender::default();
        let attempts = Arc::new(Attempts {
            schedules: schedules.clone(),
            target,
            clock: clock.clone(),
            random: random.clone(),
            metrics: metrics.clone(),
            delivery_timeout,
            claim_length: settings.claim_length,
            failure_pause: settings.poll_interval,
            slots_freed: Arc::new(Notify::new()),
            daily_runs: DailyRuns::default(),
            messages,
            held: held.subscribe(),
        });
        let limits = Limits {
            slots_per_tenant: settings.delivery_slots_per_tenant,
            slots_per_target: settings.delivery_slots_per_target,
            slots_per_host: settings.delivery_slots_per_host,
            waiting: settings.backlog_limit,
        };
        Self {
            leases: ShardLeases::new(leases, settings.lease_length, clock.clone(), random.clone()),
            held,
            polls: Polls::new(
                schedules,
                settings.poll_interval,
                settings.poll_limit,
                clock.clone(),
                random.clone(),
                metrics.clone(),
            ),
            attempts,
            backlog: Backlog::new(limits, random),
            delivery_slots: Arc::new(Semaphore::new(settings.delivery_slots)),
            settings,
            clock,
            metrics,
            #[cfg(feature = "try-it")]
            paused_targets: watch::Sender::default(),
        }
    }

    /// Which of the servers in the leases this one is.
    #[cfg(feature = "try-it")]
    pub fn server_id(&self) -> &ServerId {
        self.leases.id()
    }

    /// The targets that have a paused endpoint, for as long as this server runs.
    #[cfg(feature = "try-it")]
    pub fn paused_targets(&self) -> watch::Receiver<Vec<DueTarget>> {
        self.paused_targets.subscribe()
    }

    /// Runs until `stop` is canceled, and then until the other servers have
    /// taken over and the last deliveries have ended. Dropping the returned
    /// future stops the server and its deliveries on the spot, which loses
    /// nothing.
    pub async fn run(self, stop: CancellationToken) {
        let Self {
            settings,
            leases,
            held: held_sender,
            mut polls,
            attempts,
            mut backlog,
            delivery_slots,
            clock,
            metrics,
            #[cfg(feature = "try-it")]
            paused_targets,
        } = self;
        let mut held_leases = held_sender.subscribe();

        let work = async {
            // Dropping the set aborts its tasks.
            let mut tasks = JoinSet::new();
            let (mut leases_changed, mut first_lease_end) = (true, None);
            // Everything that calls the store or a target runs beside this loop,
            // so nothing slow can keep a due event from starting.
            loop {
                let now = clock.now();
                if leases_changed || first_lease_end.is_some_and(|end| end <= now) {
                    leases_changed = false;
                    let leases = held_leases.borrow_and_update();
                    first_lease_end = leases.next_end(now);
                    let held = leases.at(now);
                    metrics.shards_held.set(held.len() as i64);
                    polls.hold(held);
                }
                polls.start_due(&mut backlog);
                // This is the only place that starts deliveries, so none starts
                // once this loop has ended.
                while let Ok(server_slot) = delivery_slots.clone().try_acquire_owned()
                    && let Some(started) = backlog.next_to_deliver(now)
                {
                    let attempts = attempts.clone();
                    tasks.spawn(async move { attempts.make(started, server_slot).await });
                }

                metrics.waiting.set(backlog.len() as i64);
                let paused = backlog.paused_endpoints();
                metrics.paused_endpoints.set(paused as i64);
                #[cfg(feature = "try-it")]
                paused_targets.send_replace(backlog.paused_targets());

                // With no slot free, only the end of a delivery can start the
                // next one. Not looking then matters when many tenants wait.
                let next_due = (delivery_slots.available_permits() > 0)
                    .then(|| backlog.next_start(now))
                    .flatten()
                    .map(|due_at| Instant::now() + due_at.since(now));
                let next_poll = polls.next_start(&backlog);
                let wake = next_due.into_iter().chain(next_poll).min();
                tokio::select! {
                    biased;
                    changed = held_leases.changed() => match changed {
                        Ok(()) => leases_changed = true,
                        // The server was told to stop, and the others have its
                        // shards.
                        Err(_) => break,
                    },
                    Some(found) = polls.next_finished(&backlog) => backlog.add(found),
                    () = sleep_until(wake) => {}
                    // This can be later than the end of the delivery.
                    () = attempts.slots_freed.notified() => {}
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
        // The last leases are given up while the deliveries finish, so another
        // server can take those shards at once.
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
