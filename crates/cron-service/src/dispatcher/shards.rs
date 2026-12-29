use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use kv::{KvError, Version};

use crate::clock::Clock;
use crate::domain::Timestamp;
use crate::random::Random;
use crate::repository::{Lease, LeaseRepository, SHARD_COUNT};

/// The shards that this worker polls.
///
/// A worker takes any shard that nobody has a lease on, up to a fixed number,
/// and renews its leases while it runs. If it stops, its leases run out and
/// other workers take the shards. Workers never talk to each other.
pub struct ShardLeases {
    repository: LeaseRepository,
    /// New for every process, so that a restarted worker does not mistake its
    /// predecessor's leases for its own.
    owner: String,
    max_shards: usize,
    lease_length: Duration,
    held: BTreeMap<u32, HeldLease>,
    next_refresh: Timestamp,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

struct HeldLease {
    until: Timestamp,
    version: Version,
}

impl ShardLeases {
    pub fn new(
        repository: LeaseRepository,
        max_shards: usize,
        lease_length: Duration,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
    ) -> Self {
        Self {
            repository,
            owner: random.id(),
            max_shards,
            lease_length,
            held: BTreeMap::new(),
            next_refresh: clock.now(),
            clock,
            random,
        }
    }

    /// The shards whose lease has not run out.
    pub fn held(&self) -> Vec<u32> {
        let now = self.clock.now();
        self.held
            .iter()
            .filter(|(_, lease)| now < lease.until)
            .map(|(shard, _)| *shard)
            .collect()
    }

    /// Renews leases and takes free shards, about three times per lease
    /// length, so one refresh can fail without a lease running out.
    pub async fn refresh_if_due(&mut self) {
        let now = self.clock.now();
        if now < self.next_refresh {
            return;
        }
        self.next_refresh = now.plus(self.random.around(self.lease_length / 3));
        if let Err(error) = self.refresh(now).await {
            tracing::warn!(%error, "could not read the shard leases");
        }
    }

    async fn refresh(&mut self, now: Timestamp) -> Result<(), KvError> {
        let mut stored = self.repository.list().await?;
        // The table decides who holds a shard. It may say that this worker
        // lost one, or that a write whose answer was lost did succeed.
        let (mut wanted, mut free): (Vec<_>, Vec<_>) = (0..SHARD_COUNT)
            .map(|shard| (shard, stored.remove(&shard)))
            .filter(|(_, current)| {
                current.as_ref().is_none_or(|current| {
                    current.lease.owner == self.owner || current.lease.until <= now
                })
            })
            .partition(|(_, current)| {
                current
                    .as_ref()
                    .is_some_and(|current| current.lease.owner == self.owner)
            });
        // Workers that start together would otherwise all try the same shards.
        self.random.shuffle(&mut free);
        let room = self.max_shards.saturating_sub(wanted.len());
        let left_over = free.split_off(room.min(free.len()));
        wanted.extend(free);
        if !left_over.is_empty() {
            tracing::warn!(
                shards = left_over.len(),
                "nobody polls some shards: this worker has its maximum; add workers or raise max_shards"
            );
        }

        // The lease is counted from before the request, so this worker never
        // believes that it has longer than the table says.
        let lease = Lease {
            owner: self.owner.clone(),
            until: now.plus(self.lease_length),
        };
        let writes = wanted.iter().map(|(shard, current)| {
            let version = current.as_ref().map(|current| &current.version);
            self.repository.put(*shard, &lease, version)
        });
        let results = join_all(writes).await;

        let mut held = BTreeMap::new();
        for ((shard, _), result) in wanted.into_iter().zip(results) {
            match result {
                Ok(version) => {
                    let until = lease.until;
                    held.insert(shard, HeldLease { until, version });
                }
                // Another worker was faster.
                Err(KvError::Conflict) => {}
                Err(error) => {
                    tracing::warn!(shard, %error, "could not write a shard lease");
                    // An earlier lease on the shard still counts until it ends.
                    if let Some(previous) = self.held.remove(&shard) {
                        held.insert(shard, previous);
                    }
                }
            }
        }
        self.held = held;
        Ok(())
    }

    /// Gives up all leases. If this fails, they run out by themselves.
    pub async fn release(&mut self) {
        let held = std::mem::take(&mut self.held);
        let deletes = held
            .iter()
            .map(|(shard, lease)| self.repository.delete(*shard, &lease.version));
        for result in join_all(deletes).await {
            if let Err(error) = result {
                tracing::debug!(%error, "could not release a shard lease");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use kv::MemoryStore;

    use super::*;
    use crate::clock::TokioClock;
    use crate::repository::table_schema;
    use crate::test_support::seconds;

    const LEASE: Duration = Duration::from_secs(15);

    struct Fixture {
        store: Arc<MemoryStore>,
        clock: Arc<TokioClock>,
        random: Arc<Random>,
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                store: Arc::new(MemoryStore::new(table_schema("test"))),
                clock: Arc::new(TokioClock::starting_at(seconds(0))),
                random: Arc::new(Random::from_seed(1)),
            }
        }

        fn worker(&self, max_shards: usize) -> ShardLeases {
            ShardLeases::new(
                LeaseRepository::new(self.store.clone()),
                max_shards,
                LEASE,
                self.clock.clone(),
                self.random.clone(),
            )
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_worker_can_hold_every_shard() {
        let mut worker = Fixture::new().worker(16);
        worker.refresh_if_due().await;
        assert_eq!(worker.held(), (0..SHARD_COUNT).collect::<Vec<_>>());
    }

    #[tokio::test(start_paused = true)]
    async fn workers_hold_different_shards() {
        let fixture = Fixture::new();
        let (mut a, mut b, mut spare) = (fixture.worker(8), fixture.worker(8), fixture.worker(8));
        for worker in [&mut a, &mut b, &mut spare] {
            worker.refresh_if_due().await;
        }
        let mut all = [a.held(), b.held()].concat();
        all.sort();
        assert_eq!(all, (0..SHARD_COUNT).collect::<Vec<_>>());
        assert_eq!(spare.held(), Vec::<u32>::new());
    }

    #[tokio::test(start_paused = true)]
    async fn renewed_leases_do_not_run_out() {
        let mut worker = Fixture::new().worker(16);
        for _ in 0..100 {
            worker.refresh_if_due().await;
            tokio::time::advance(Duration::from_secs(1)).await;
            assert_eq!(worker.held().len(), 16);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn another_worker_takes_over_when_leases_run_out() {
        let fixture = Fixture::new();
        let (mut stopped, mut other) = (fixture.worker(16), fixture.worker(16));
        stopped.refresh_if_due().await;
        other.refresh_if_due().await;
        assert!(other.held().is_empty());

        tokio::time::advance(LEASE).await;
        assert!(stopped.held().is_empty());
        other.refresh_if_due().await;
        assert_eq!(other.held().len(), 16);

        // The first worker was only slow. It finds out that it lost its shards.
        stopped.refresh_if_due().await;
        assert!(stopped.held().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn released_shards_are_free_at_once() {
        let fixture = Fixture::new();
        let (mut stopping, mut other) = (fixture.worker(16), fixture.worker(16));
        stopping.refresh_if_due().await;
        stopping.release().await;
        assert!(stopping.held().is_empty());
        other.refresh_if_due().await;
        assert_eq!(other.held().len(), 16);
    }
}
