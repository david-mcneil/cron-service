//! Runs servers without a network, on a clock that the program moves, and reads
//! what they have written in the table.
//!
//! The page that is built from `crates/try-it` shows with this how the service
//! works. Its servers are put together by `parts`, like those in production. Only
//! the store, the clock and the way to the targets are the page's own.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use kv::{KvStore, MAX_INTEGER};
use serde::Serialize;
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::clock::{Clock, TokioClock};
use crate::config::Config;
pub use crate::delivery::{DeliveryError, HeldSlots, OutgoingRequest, SendRequest};
use crate::domain::{KeyHash, Listed, Name, Schedule, State, Timestamp};
use crate::metrics::Metrics;
use crate::parts::{Outside, Parts};
use crate::random::Random;
use crate::storage::{
    DueItem, DueTarget, LeaseStorage, SHARD_COUNT, ScheduleStorage, StorageError,
};

type Error = Box<dyn std::error::Error + Send + Sync>;

/// Follows the paused timer of the Tokio runtime that it was made in.
#[derive(Clone)]
pub struct SimulatedClock {
    clock: Arc<TokioClock>,
    runtime: Handle,
}

impl SimulatedClock {
    /// `start` is in milliseconds since 1970.
    pub fn starting_at(start: i64) -> Self {
        let start = Timestamp::from_millis(start);
        Self {
            clock: Arc::new(TokioClock::starting_at(start)),
            runtime: Handle::current(),
        }
    }

    /// In milliseconds since 1970.
    pub fn now(&self) -> i64 {
        // Outside its runtime, the timer would give the real time.
        let _inside = self.runtime.enter();
        self.clock.now().as_millis()
    }
}

/// A server of the page.
pub struct SimulatedServer {
    id: String,
    router: Router,
    metrics: Metrics,
    paused_targets: watch::Receiver<Vec<DueTarget>>,
    dispatcher: JoinHandle<()>,
    others: [JoinHandle<()>; 2],
    stop: CancellationToken,
}

/// How much a server has to do at the moment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Load {
    /// Events that it holds and has not started.
    pub waiting: i64,
    /// Deliveries in progress.
    pub delivering: i64,
}

impl SimulatedServer {
    /// Starts a server beside the others that use this store. The same `seed`
    /// gives the same random choices. `keys` has pairs of a tenant and its API key.
    pub async fn start(
        config: Config,
        store: Arc<dyn KvStore>,
        clock: &SimulatedClock,
        seed: u64,
        client: Arc<dyn SendRequest>,
        keys: &[(&str, &str)],
    ) -> Result<Self, Error> {
        let metrics = Metrics::new()?;
        let outside = Outside {
            store,
            clock: clock.clock.clone(),
            random: Arc::new(Random::from_seed(seed)),
            metrics: metrics.clone(),
        };
        let parts = Parts::new(config, outside, |_| Ok::<_, StorageError>(client)).await?;
        for (tenant, key) in keys {
            let tenant = Name::try_from(*tenant)?;
            parts.keys.add(KeyHash::of(key), tenant).await?;
        }
        let stop = CancellationToken::new();
        Ok(Self {
            id: parts.dispatcher.server_id().to_string(),
            router: parts.router,
            metrics,
            paused_targets: parts.dispatcher.paused_targets(),
            dispatcher: tokio::spawn(parts.dispatcher.run(stop.clone())),
            others: [
                tokio::spawn(parts.keys.run(stop.clone())),
                tokio::spawn(parts.host_rules.run(stop.clone())),
            ],
            stop,
        })
    }

    /// The name that the server has in the leases.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Answers requests as the API of this server.
    pub fn router(&self) -> Router {
        self.router.clone()
    }

    pub fn load(&self) -> Load {
        Load {
            waiting: self.metrics.waiting.get(),
            delivering: self.metrics.slots_in_use.get(),
        }
    }

    /// The targets that have an endpoint to which this server sends only one event now
    /// and then, as pairs of a tenant and a host.
    pub fn paused(&self) -> Vec<(String, String)> {
        let targets = self.paused_targets.borrow();
        let pairs = targets.iter();
        pairs
            .map(|target| (target.tenant.to_string(), target.host.clone()))
            .collect()
    }

    /// Asks the server to stop once the others have its shards. That takes a
    /// while, until [`Self::has_stopped`] says so.
    pub fn stop(&self) {
        self.stop.cancel();
    }

    pub fn has_stopped(&self) -> bool {
        self.dispatcher.is_finished()
    }

    /// Ends the server on the spot, as if its process had been killed.
    pub fn kill(&self) {
        self.dispatcher.abort();
        self.others.iter().for_each(JoinHandle::abort);
    }
}

/// What the servers have written in the table.
#[derive(Debug, Serialize)]
pub struct Table {
    /// For each shard, the ID of the server whose lease has not run out.
    pub shards: Vec<Option<String>>,
    /// All schedules, by tenant and then the oldest first.
    pub schedules: Vec<StoredSchedule>,
}

/// A schedule as the page shows it. Times are in milliseconds since 1970.
#[derive(Debug, Serialize)]
pub struct StoredSchedule {
    pub tenant: String,
    pub name: String,
    pub url: String,
    /// The part of the due index that lists it, if it has work left. A retry moves
    /// it to another one.
    pub shard: Option<u32>,
    /// `scheduled`, `delivering`, `delivered`, `failed` or `canceled`.
    pub state: &'static str,
    /// When a server has to look at it next, or when it finished.
    pub at: i64,
    pub attempts: u32,
    pub last_error: Option<String>,
    pub is_recurring: bool,
}

impl Table {
    /// Reads the table as it is at the moment. `store` should be one that always
    /// works, and not the one that the servers use.
    pub async fn read(
        store: Arc<dyn KvStore>,
        clock: &SimulatedClock,
        tenants: &[&str],
    ) -> Result<Self, Error> {
        let now = Timestamp::from_millis(clock.now());
        let leases = LeaseStorage::new(store.clone()).list().await?;
        let storage = ScheduleStorage::new(store, Duration::ZERO);
        let shards = (0..SHARD_COUNT).map(|shard| {
            let lease = &leases.shards.get(&shard)?.lease;
            (now < lease.until).then(|| lease.owner.to_string())
        });
        let mut table = Self {
            shards: shards.collect(),
            schedules: Vec::new(),
        };
        for tenant in tenants {
            let tenant = Name::try_from(*tenant)?;
            let mut after = None;
            loop {
                let page = storage.list(&tenant, now, &Listed::All, 100, after.as_ref());
                let page = page.await?;
                table
                    .schedules
                    .extend(page.schedules.iter().map(StoredSchedule::from));
                after = page.next;
                if after.is_none() {
                    break;
                }
            }
        }
        table.find_shards(&storage).await?;
        Ok(table)
    }

    /// Fills in which shard lists each schedule. Only the index says that.
    async fn find_shards(&mut self, storage: &ScheduleStorage) -> Result<(), Error> {
        let end_of_time = Timestamp::from_millis(MAX_INTEGER);
        let mut shards = HashMap::new();
        for shard in 0..SHARD_COUNT {
            let mut cursor = None;
            loop {
                let page = storage.find_due(shard, end_of_time, 1000, cursor).await?;
                let listed = page.items.iter().filter_map(DueItem::schedule);
                shards.extend(
                    listed.map(|(tenant, name)| ((tenant.to_string(), name.to_string()), shard)),
                );
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
        }
        for schedule in &mut self.schedules {
            let key = (schedule.tenant.clone(), schedule.name.clone());
            schedule.shard = shards.get(&key).copied();
        }
        Ok(())
    }
}

impl From<&Schedule> for StoredSchedule {
    fn from(schedule: &Schedule) -> Self {
        let (state, at) = match &schedule.progress.state {
            State::Scheduled { due_at } => ("scheduled", due_at),
            State::Delivering { claimed_until, .. } => ("delivering", claimed_until),
            State::Delivered { at } => ("delivered", at),
            State::Failed { at } => ("failed", at),
            State::Canceled { at } => ("canceled", at),
        };
        Self {
            tenant: schedule.tenant.to_string(),
            name: schedule.name.to_string(),
            url: schedule.request.target.url.to_string(),
            shard: None,
            state,
            at: at.as_millis(),
            attempts: schedule.progress.attempts,
            last_error: schedule.progress.last_error.clone(),
            is_recurring: schedule.progress.run.is_some(),
        }
    }
}
