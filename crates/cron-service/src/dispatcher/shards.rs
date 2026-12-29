use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::{join, join_all, join3};
use kv::{KvError, Version};

use crate::clock::Clock;
use crate::domain::{Timestamp, WorkerId};
use crate::random::Random;
use crate::repository::{Lease, LeaseRepository, Leases, Presence, SHARD_COUNT};

/// How long after a worker's entry has run out the others remove it. By then it
/// has run out by every worker's clock.
const LEFTOVER_AFTER: Duration = Duration::from_secs(60);

/// The most entries of crashed workers that one refresh removes.
const LEFTOVERS_PER_REFRESH: usize = 10;

/// The shards that this worker polls.
///
/// Every worker keeps an entry in a list of running workers. From that list,
/// each works out how many shards every worker should have. All of them apply
/// the same rules to the same list, so nobody has to coordinate them:
///
/// - A worker takes every shard that is free, even beyond its own quota. A
///   shard is therefore never left alone to keep the numbers even.
/// - A worker below its quota takes shards from workers above theirs. The
///   previous holder goes on polling until it notices, so there is no gap.
/// - A worker never gives up a shard in the hope that another will take it.
/// - A worker that has just started has to prove itself first, see [`quotas`].
///
/// A worker that crashes stops renewing its entry and its leases, and they run
/// out together.
pub struct ShardLeases {
    repository: LeaseRepository,
    /// New for every process, so that a restarted worker does not mistake its
    /// predecessor's leases for its own.
    id: WorkerId,
    since: Timestamp,
    lease_length: Duration,
    /// Always [`SHARD_COUNT`], except in a test.
    shard_count: u32,
    held: BTreeMap<u32, HeldLease>,
    /// The version of this worker's entry in the list of running workers.
    entry: Option<Version>,
    next_refresh: Timestamp,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

struct HeldLease {
    until: Timestamp,
    version: Version,
}

/// A shard to lease, with the version of its present lease if it has one.
type Wanted = (u32, Option<Version>);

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
            since: clock.now(),
            lease_length,
            shard_count: SHARD_COUNT,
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

    /// Renews leases and takes more shards if it should, about three times per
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
        let stored = self.repository.list().await?;
        let wanted = self.choose(&stored, now);
        let entry = stored.workers.get(&self.id).map(|entry| &entry.version);

        // Leases are counted from before the request, so this worker never
        // believes that it has longer than the table says. The entry gets the
        // same end, so that the others notice both at once after a crash.
        let until = now.plus(self.lease_length);
        let presence = Presence {
            since: self.since,
            until,
        };
        let lease = Lease {
            owner: self.id.clone(),
            until,
        };
        let put_entry = self.repository.put_worker(&self.id, &presence, entry);
        let put_shards =
            join_all(wanted.iter().map(|(shard, version)| {
                self.repository.put_shard(*shard, &lease, version.as_ref())
            }));
        let remove_leftovers = self.remove_leftovers(&stored, now);
        let (entry_result, shard_results, ()) =
            join3(put_entry, put_shards, remove_leftovers).await;

        match entry_result {
            Ok(version) => self.entry = Some(version),
            // The next refresh reads what the table has and tries again.
            Err(error) => tracing::warn!(%error, "could not renew this worker's entry"),
        }
        let mut held = BTreeMap::new();
        for ((shard, _), result) in wanted.into_iter().zip(shard_results) {
            match result {
                Ok(version) => {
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

    /// The shards to lease or keep, going by what is in the table.
    fn choose(&self, stored: &Leases, now: Timestamp) -> Vec<Wanted> {
        let others = stored
            .workers
            .iter()
            .filter(|(id, other)| **id != self.id && now < other.presence.until)
            .map(|(id, other)| (id, other.presence.since));
        let running = others.chain([(&self.id, self.since)]).collect();
        let quotas = quotas(self.shard_count, &running, now, self.lease_length);

        // The table decides who holds a shard. It may say that this worker
        // lost one, or that a write whose answer was lost did succeed.
        let (mut wanted, mut free) = (Vec::new(), Vec::new());
        let mut of_others: BTreeMap<&WorkerId, Vec<Wanted>> = BTreeMap::new();
        for shard in 0..self.shard_count {
            let Some(current) = stored.shards.get(&shard) else {
                free.push((shard, None));
                continue;
            };
            let found = (shard, Some(current.version.clone()));
            if current.lease.owner == self.id {
                wanted.push(found);
            } else if current.lease.until <= now {
                free.push(found);
            } else {
                of_others
                    .entry(&current.lease.owner)
                    .or_default()
                    .push(found);
            }
        }
        let Some(quota) = quotas.get(&self.id) else {
            return wanted;
        };
        wanted.extend(free);

        let mut surplus = Vec::new();
        for (owner, mut shards) in of_others {
            let quota = quotas.get(owner).copied().unwrap_or(0);
            // Random, so that workers do not all try to take the same ones.
            self.random.shuffle(&mut shards);
            surplus.extend(shards.into_iter().skip(quota));
        }
        self.random.shuffle(&mut surplus);
        let room = quota.saturating_sub(wanted.len());
        wanted.extend(surplus.into_iter().take(room));
        wanted
    }

    /// Removes the entries of workers that crashed. They have no effect any
    /// more, but every refresh of every worker has to read them.
    async fn remove_leftovers(&self, stored: &Leases, now: Timestamp) {
        let mut leftovers: Vec<_> = stored
            .workers
            .iter()
            .filter(|(id, other)| {
                **id != self.id && other.presence.until.plus(LEFTOVER_AFTER) <= now
            })
            .collect();
        self.random.shuffle(&mut leftovers);
        let deletes = leftovers
            .into_iter()
            .take(LEFTOVERS_PER_REFRESH)
            .map(|(id, other)| self.repository.delete_worker(id, &other.version));
        for error in join_all(deletes).await.into_iter().filter_map(Result::err) {
            // Usually another worker has done it already.
            tracing::debug!(%error, "could not remove the entry of a crashed worker");
        }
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

/// How many shards each worker should have. The quotas add up to `shards` and
/// differ by one at most. With more workers than shards, some get none.
///
/// A worker counts once it has run for `probation`. Otherwise one that crashes
/// again and again, soon after each start, would keep taking shards with it.
/// Workers that started within that time of the oldest one also count, so
/// that a new fleet divides the shards from the beginning.
fn quotas<'a>(
    shards: u32,
    running: &BTreeMap<&'a WorkerId, Timestamp>,
    now: Timestamp,
    probation: Duration,
) -> BTreeMap<&'a WorkerId, usize> {
    let Some(oldest) = running.values().min() else {
        return BTreeMap::new();
    };
    let counted: Vec<_> = running
        .iter()
        .filter(|(_, since)| since.plus(probation) <= now || **since <= oldest.plus(probation))
        .map(|(id, _)| *id)
        .collect();
    let (each, remainder) = (
        shards as usize / counted.len(),
        shards as usize % counted.len(),
    );
    // The first ones share the remainder.
    counted
        .into_iter()
        .enumerate()
        .map(|(index, id)| (id, each + usize::from(index < remainder)))
        .collect()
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

        fn worker(&self) -> ShardLeases {
            ShardLeases::new(
                LeaseRepository::new(self.store.clone()),
                LEASE,
                self.clock.clone(),
                self.random.clone(),
            )
        }
    }

    /// Lets the workers run for some time. Returns the longest time that any
    /// shard went without a holder, in seconds.
    async fn run(workers: &mut [ShardLeases], time: Duration) -> u64 {
        let mut gaps = Gaps::default();
        for _ in 0..time.as_secs() {
            for worker in workers.iter_mut() {
                worker.refresh_if_due().await;
            }
            gaps.observe(workers);
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        gaps.longest
    }

    /// For how long shards have had no holder, watched once a second.
    #[derive(Default)]
    struct Gaps {
        current: BTreeMap<u32, u64>,
        longest: u64,
    }

    impl Gaps {
        fn observe(&mut self, workers: &[ShardLeases]) {
            let all = all_held(workers);
            for shard in 0..SHARD_COUNT {
                let gap = self.current.entry(shard).or_default();
                *gap = if all.contains(&shard) { 0 } else { *gap + 1 };
                self.longest = self.longest.max(*gap);
            }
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
        let count = workers[0].shard_count;
        assert_eq!(all_held(workers), (0..count).collect::<Vec<_>>());
        let mut shares: Vec<_> = workers.iter().map(|worker| worker.held().len()).collect();
        shares.sort_by(|a, b| b.cmp(a));
        shares
    }

    /// Until a worker's probation has ended and all have refreshed twice.
    const JOIN: Duration = Duration::from_secs(15 + 12);

    #[test]
    fn quotas_add_up_and_differ_by_one_at_most() {
        for shards in [1, 16, 32] {
            for workers in 1..=40 {
                let ids: Vec<WorkerId> = (0..workers).map(|id| format!("{id:02}").into()).collect();
                let running = ids.iter().map(|id| (id, seconds(0))).collect();
                let quotas = quotas(shards, &running, seconds(0), LEASE);
                assert_eq!(quotas.len(), workers);
                assert_eq!(quotas.values().sum::<usize>(), shards as usize);
                let (most, least) = (quotas.values().max(), quotas.values().min());
                assert!(most.unwrap() - least.unwrap() <= 1, "{quotas:?}");
            }
        }
    }

    #[test]
    fn a_worker_counts_once_it_has_run_for_a_while() {
        let counted = |running: &[(&'static str, i64)], now| {
            let running: Vec<(WorkerId, _)> = running
                .iter()
                .map(|(id, at)| (id.to_string().into(), seconds(*at)))
                .collect();
            let running = running.iter().map(|(id, at)| (id, *at)).collect();
            let quotas = quotas(16, &running, seconds(now), LEASE);
            quotas
                .into_keys()
                .map(WorkerId::to_string)
                .collect::<Vec<_>>()
        };
        // A fleet that starts together.
        assert_eq!(counted(&[("a", 0), ("b", 9)], 9), ["a", "b"]);
        // One that joins later.
        assert_eq!(counted(&[("a", 0), ("b", 100)], 114), ["a"]);
        assert_eq!(counted(&[("a", 0), ("b", 100)], 115), ["a", "b"]);
        // One that is left alone.
        assert_eq!(counted(&[("b", 100)], 100), ["b"]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_on_its_own_holds_every_shard() {
        let mut workers = [Fixture::new().worker()];
        workers[0].refresh_if_due().await;
        assert_eq!(shares(&workers), [16]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_worker_gets_its_share_without_a_gap() {
        let fixture = Fixture::new();
        let mut workers = vec![fixture.worker()];
        run(&mut workers, Duration::from_secs(30)).await;
        for expected in [vec![8, 8], vec![6, 5, 5], vec![4; 4], vec![4, 3, 3, 3, 3]] {
            workers.push(fixture.worker());
            assert_eq!(run(&mut workers, JOIN).await, 0);
            assert_eq!(shares(&workers), expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn workers_that_start_together_share_from_the_beginning() {
        let fixture = Fixture::new();
        let mut workers: Vec<_> = (0..4).map(|_| fixture.worker()).collect();
        assert_eq!(run(&mut workers, Duration::from_secs(12)).await, 0);
        assert_eq!(shares(&workers), [4; 4]);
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
        let slow = workers.remove(1);
        // Until the leases have run out, and then one refresh.
        let gap = run(&mut workers, LEASE + Duration::from_secs(12)).await;
        assert!((10..=21).contains(&gap), "{gap} s");
        assert_eq!(shares(&workers), [8, 8]);

        // The worker was only slow. It finds out that it lost its shards, and
        // gets a share again.
        assert!(slow.held().is_empty());
        workers.push(slow);
        assert_eq!(run(&mut workers, Duration::from_secs(12)).await, 0);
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
        let gap = run(&mut workers, Duration::from_secs(7)).await;
        assert!(gap <= 6, "{gap} s");
        assert_eq!(shares(&workers), [16]);
    }

    /// A worker that crashes soon after every start, each time with a new ID,
    /// must not cost the others a single shard.
    #[tokio::test(start_paused = true)]
    async fn a_worker_that_keeps_crashing_takes_no_shards_along() {
        for every in [1, 2, 4, 7, 10, 14] {
            for seed in 0..10 {
                let mut fixture = Fixture::new();
                fixture.random = Arc::new(Random::from_seed(seed));
                let mut workers = vec![fixture.worker(), fixture.worker(), fixture.worker()];
                run(&mut workers, Duration::from_secs(30)).await;
                for _ in 0..300 / every {
                    // The last one is replaced without having released anything.
                    workers.truncate(3);
                    workers.push(fixture.worker());
                    let gap = run(&mut workers, Duration::from_secs(every)).await;
                    assert_eq!(gap, 0, "restarted every {every} s, seed {seed}");
                }
            }
        }
    }

    /// Whatever the workers do, a shard waits no longer than it takes a lease
    /// to run out and the next worker to notice.
    #[tokio::test(start_paused = true)]
    async fn no_shard_waits_longer_than_after_one_crash() {
        for seed in 0..100 {
            let mut fixture = Fixture::new();
            fixture.random = Arc::new(Random::from_seed(seed));
            // One that never stops, so that somebody is there to take over.
            let mut workers = vec![fixture.worker()];
            let mut gaps = Gaps::default();
            for _ in 0..600 {
                if fixture.random.fraction() < 0.1 {
                    workers.push(fixture.worker());
                }
                if workers.len() > 1 && fixture.random.fraction() < 0.1 {
                    let last = workers.len() - 1;
                    let index = 1 + (fixture.random.fraction() * last as f64) as usize;
                    let mut stopped = workers.remove(index);
                    if fixture.random.fraction() < 0.5 {
                        stopped.release().await;
                    }
                }
                for worker in &mut workers {
                    worker.refresh_if_due().await;
                }
                gaps.observe(&workers);
                tokio::time::advance(Duration::from_secs(1)).await;
            }
            assert!(gaps.longest <= 21, "{} s, seed {seed}", gaps.longest);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_entries_of_crashed_workers_are_removed() {
        let fixture = Fixture::new();
        for _ in 0..50 {
            fixture.worker().refresh_if_due().await;
        }
        let repository = LeaseRepository::new(fixture.store.clone());
        assert_eq!(repository.list().await.unwrap().workers.len(), 50);

        let mut workers = vec![fixture.worker(), fixture.worker()];
        run(&mut workers, Duration::from_secs(60)).await;
        assert_eq!(repository.list().await.unwrap().workers.len(), 52);
        run(&mut workers, Duration::from_secs(45)).await;
        assert_eq!(repository.list().await.unwrap().workers.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn with_more_workers_than_shards_some_have_none() {
        let fixture = Fixture::new();
        let mut workers: Vec<_> = (0..20).map(|_| fixture.worker()).collect();
        run(&mut workers, Duration::from_secs(60)).await;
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
            workers[index].shard_count = 2 * SHARD_COUNT;
            // Only counts the shards that old workers know.
            let gap = run(&mut workers, JOIN).await;
            assert!(gap <= 6, "{gap} s");
        }
        run(&mut workers, JOIN).await;
        assert_eq!(shares(&workers), [11, 11, 10]);
    }
}
