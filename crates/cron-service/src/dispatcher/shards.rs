use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::{join, join_all, join3};
use kv::{KvError, Version};

use crate::clock::Clock;
use crate::domain::Timestamp;
use crate::random::Random;
use crate::repository::{Lease, LeaseRepository, SHARD_COUNT, SHARDS_IN_USE, StoredLease};

/// The shards that this worker polls.
///
/// Every worker keeps an entry in a list of running workers. From that list,
/// each works out how many shards it should have, gives up what it has beyond
/// that and takes free shards up to it. All workers apply the same rule to the
/// same list, so nobody has to coordinate them.
///
/// A worker that crashes stops renewing its entry and its leases. They run out
/// together, and the others then divide its shards.
pub struct ShardLeases {
    repository: LeaseRepository,
    /// New for every process, so that a restarted worker does not mistake its
    /// predecessor's leases for its own.
    id: String,
    lease_length: Duration,
    shards: Shards,
    held: BTreeMap<u32, HeldLease>,
    /// The version of this worker's entry in the list of running workers.
    entry: Option<Version>,
    next_refresh: Timestamp,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

/// See [`SHARD_COUNT`] and [`SHARDS_IN_USE`].
#[derive(Clone, Copy)]
struct Shards {
    count: u32,
    in_use: u32,
}

struct HeldLease {
    until: Timestamp,
    version: Version,
}

impl ShardLeases {
    pub fn new(
        repository: LeaseRepository,
        lease_length: Duration,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
    ) -> Self {
        Self {
            repository,
            id: random.id(),
            lease_length,
            shards: Shards {
                count: SHARD_COUNT,
                in_use: SHARDS_IN_USE,
            },
            held: BTreeMap::new(),
            entry: None,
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

    /// Renews leases and adjusts the number of shards, about three times per
    /// lease length, so one refresh can fail without a lease running out.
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
        let entry = stored.workers.remove(&self.id);
        let others = stored
            .workers
            .iter()
            .filter(|(_, other)| now < other.lease.until)
            .map(|(id, _)| id.as_str());
        let quota = quota(self.shards.count, &self.id, others);

        // The table decides who holds a shard. It may say that this worker
        // lost one, or that a write whose answer was lost did succeed.
        let is_mine = |current: &Option<StoredLease>| {
            current
                .as_ref()
                .is_some_and(|current| current.lease.owner == self.id)
        };
        let is_free = |current: &Option<StoredLease>| {
            current
                .as_ref()
                .is_none_or(|current| current.lease.until <= now)
        };
        let mut wanted: Vec<_> = (0..self.shards.count)
            .map(|shard| (shard, stored.shards.remove(&shard)))
            .filter(|(_, current)| is_mine(current) || is_free(current))
            .collect();
        // Workers that refresh together would otherwise try the same shards.
        self.random.shuffle(&mut wanted);
        // Shards that nothing is in yet come last, so that they never keep a
        // worker from taking one that has schedules.
        wanted.sort_by_key(|(shard, current)| (*shard >= self.shards.in_use, !is_mine(current)));
        let beyond_quota = wanted.split_off(quota.min(wanted.len()));
        let surplus: Vec<_> = beyond_quota
            .into_iter()
            .filter(|(_, current)| is_mine(current))
            .filter_map(|(shard, current)| Some((shard, current?.version)))
            .collect();

        // The lease is counted from before the request, so this worker never
        // believes that it has longer than the table says. The entry gets the
        // same end, so that the others notice both at once after a crash.
        let lease = Lease {
            owner: self.id.clone(),
            until: now.plus(self.lease_length),
        };
        let entry_version = entry.as_ref().map(|entry| &entry.version);
        let put_entry = self.repository.put_worker(&lease, entry_version);
        let put_shards = join_all(wanted.iter().map(|(shard, current)| {
            let version = current.as_ref().map(|current| &current.version);
            self.repository.put_shard(*shard, &lease, version)
        }));
        let delete_surplus = join_all(
            surplus
                .iter()
                .map(|(shard, version)| self.repository.delete_shard(*shard, version)),
        );
        let (entry_result, shard_results, delete_results) =
            join3(put_entry, put_shards, delete_surplus).await;

        match entry_result {
            Ok(version) => self.entry = Some(version),
            // The next refresh reads what the table has and tries again.
            Err(error) => tracing::warn!(%error, "could not renew this worker's entry"),
        }
        // The surplus is no longer polled even if the delete failed. The lease
        // then runs out, or the next refresh tries again.
        for error in delete_results.into_iter().filter_map(Result::err) {
            tracing::debug!(%error, "could not give up a shard");
        }
        let mut held = BTreeMap::new();
        for ((shard, _), result) in wanted.into_iter().zip(shard_results) {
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

    /// Gives up all shards and leaves the list of running workers. Whatever
    /// fails here runs out by itself.
    pub async fn release(&mut self) {
        let held = std::mem::take(&mut self.held);
        let entry = self.entry.take();
        let delete_shards = join_all(
            held.iter()
                .map(|(shard, lease)| self.repository.delete_shard(*shard, &lease.version)),
        );
        let delete_entry = async {
            match &entry {
                Some(version) => self.repository.delete_worker(&self.id, version).await,
                None => Ok(()),
            }
        };
        let (shard_results, entry_result) = join(delete_shards, delete_entry).await;
        for result in shard_results.into_iter().chain([entry_result]) {
            if let Err(error) = result {
                tracing::debug!(%error, "could not release a lease");
            }
        }
    }
}

/// How many of the shards the worker `id` should have. The quotas of all
/// running workers add up to `shards` and differ by one at most. With more
/// workers than shards, some get none.
fn quota<'a>(shards: u32, id: &str, others: impl Iterator<Item = &'a str>) -> usize {
    let (mut workers, mut before) = (1, 0);
    for other in others {
        workers += 1;
        before += usize::from(other < id);
    }
    let shards = shards as usize;
    // The workers that come first share the remainder.
    shards / workers + usize::from(before < shards % workers)
}

#[cfg(test)]
mod tests {
    use std::time::UNIX_EPOCH;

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
            let clock = Arc::new(TokioClock::starting_at(seconds(0)));
            let store_clock = clock.clone();
            let store = MemoryStore::new(table_schema("test")).with_clock(move || {
                UNIX_EPOCH + Duration::from_millis(store_clock.now().as_millis() as u64)
            });
            Self {
                store: Arc::new(store),
                clock,
                random: Arc::new(Random::from_seed(1)),
            }
        }

        fn worker(&self) -> ShardLeases {
            ShardLeases::new(
                LeaseRepository::new(self.store.clone()),
                LEASE,
                self.clock.clone(),
                self.random.clone(),
            )
        }
    }

    /// Lets the workers run for some time, and checks at every moment that no
    /// shard has two holders.
    async fn run(workers: &mut [ShardLeases], time: Duration) {
        for _ in 0..time.as_secs() {
            for worker in workers.iter_mut() {
                worker.refresh_if_due().await;
            }
            let all = all_held(workers);
            assert!(all.windows(2).all(|pair| pair[0] != pair[1]), "{all:?}");
            tokio::time::advance(Duration::from_secs(1)).await;
        }
    }

    fn all_held(workers: &[ShardLeases]) -> Vec<u32> {
        let mut all: Vec<_> = workers.iter().flat_map(ShardLeases::held).collect();
        all.sort();
        all
    }

    /// Checks that every shard has one holder and returns how many each worker
    /// has, largest first.
    fn shares(workers: &[ShardLeases]) -> Vec<usize> {
        let count = workers[0].shards.count;
        assert_eq!(all_held(workers), (0..count).collect::<Vec<_>>());
        let mut shares: Vec<_> = workers.iter().map(|worker| worker.held().len()).collect();
        shares.sort_by(|a, b| b.cmp(a));
        shares
    }

    #[test]
    fn quotas_add_up_and_differ_by_one_at_most() {
        for shards in [1, 16, 32] {
            for workers in 1..=40 {
                let ids: Vec<_> = (0..workers).map(|index| format!("{index:02}")).collect();
                let quotas: Vec<_> = ids
                    .iter()
                    .map(|id| {
                        let others = ids.iter().filter(|other| *other != id);
                        quota(shards, id, others.map(String::as_str))
                    })
                    .collect();
                assert_eq!(quotas.iter().sum::<usize>(), shards as usize);
                let (most, least) = (quotas.iter().max(), quotas.iter().min());
                assert!(most.unwrap() - least.unwrap() <= 1, "{quotas:?}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_on_its_own_holds_every_shard() {
        let mut workers = [Fixture::new().worker()];
        workers[0].refresh_if_due().await;
        assert_eq!(shares(&workers), [16]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_worker_gets_its_share_from_the_others() {
        let fixture = Fixture::new();
        let mut workers = vec![fixture.worker()];
        run(&mut workers, LEASE).await;
        for expected in [vec![8, 8], vec![6, 5, 5], vec![4; 4], vec![4, 3, 3, 3, 3]] {
            workers.push(fixture.worker());
            // The others see the new worker at their next refresh, and it sees
            // the free shards at its own.
            run(&mut workers, Duration::from_secs(12)).await;
            assert_eq!(shares(&workers), expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn shards_stay_where_they_are_while_nothing_changes() {
        let fixture = Fixture::new();
        let mut workers = [fixture.worker(), fixture.worker(), fixture.worker()];
        run(&mut workers, Duration::from_secs(30)).await;
        assert_eq!(shares(&workers), [6, 5, 5]);
        let held = |workers: &[ShardLeases]| workers.iter().map(|w| w.held()).collect::<Vec<_>>();
        let before = held(&workers);
        for _ in 0..100 {
            run(&mut workers, Duration::from_secs(1)).await;
            assert_eq!(held(&workers), before);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_others_take_over_after_a_crash() {
        let fixture = Fixture::new();
        let mut workers = vec![fixture.worker(), fixture.worker(), fixture.worker()];
        run(&mut workers, Duration::from_secs(30)).await;
        let mut slow = workers.remove(1);
        let before: Vec<_> = workers.iter().map(ShardLeases::held).collect();
        // Until the leases have run out, and then one refresh.
        run(&mut workers, LEASE + Duration::from_secs(6)).await;
        assert_eq!(shares(&workers), [8, 8]);
        // Swapping shards would interrupt their polls for nothing.
        for (worker, kept) in workers.iter().zip(&before) {
            let held = worker.held();
            assert!(kept.iter().all(|shard| held.contains(shard)));
        }

        // The worker was only slow. It finds out that it lost its shards, and
        // gets a share again.
        assert!(slow.held().is_empty());
        slow.refresh_if_due().await;
        assert!(slow.held().is_empty());
        workers.push(slow);
        run(&mut workers, Duration::from_secs(12)).await;
        assert_eq!(shares(&workers), [6, 5, 5]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_others_take_over_sooner_after_an_orderly_stop() {
        let fixture = Fixture::new();
        let mut workers = vec![fixture.worker(), fixture.worker()];
        run(&mut workers, Duration::from_secs(30)).await;
        let mut stopping = workers.remove(0);
        stopping.release().await;
        assert!(stopping.held().is_empty());
        run(&mut workers, Duration::from_secs(6)).await;
        assert_eq!(shares(&workers), [16]);
    }

    #[tokio::test(start_paused = true)]
    async fn with_more_workers_than_shards_some_have_none() {
        let fixture = Fixture::new();
        let mut workers: Vec<_> = (0..20).map(|_| fixture.worker()).collect();
        run(&mut workers, Duration::from_secs(40)).await;
        assert_eq!(shares(&workers), [vec![1; 16], vec![0; 4]].concat());
    }

    /// The first of the two deployments that add shards. Old workers do not
    /// know about the new shards, and must not be left alone with the old ones.
    #[tokio::test(start_paused = true)]
    async fn shards_in_use_have_a_holder_while_more_are_being_added() {
        let fixture = Fixture::new();
        let mut workers = vec![fixture.worker(), fixture.worker(), fixture.worker()];
        run(&mut workers, Duration::from_secs(30)).await;
        for index in 0..workers.len() {
            workers[index].release().await;
            workers[index] = fixture.worker();
            workers[index].shards.count = 32;
            run(&mut workers, Duration::from_secs(20)).await;
            let all = all_held(&workers);
            let in_use: Vec<_> = all.into_iter().filter(|shard| *shard < 16).collect();
            assert_eq!(in_use, (0..16).collect::<Vec<_>>());
        }
        run(&mut workers, Duration::from_secs(20)).await;
        assert_eq!(shares(&workers), [11, 11, 10]);
    }
}
