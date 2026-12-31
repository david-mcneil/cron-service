//! Divides the shards between the servers, without one server being in charge.
//!
//! A shard is one of the parts that the index of due schedules is split into. A
//! server polls only the shards on which it has a lease, which is a right that
//! runs out unless it is renewed. When a server crashes, its leases run out,
//! and the others take over its shards. One that is told to stop goes on polling
//! until the others have them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::{join, join_all, join3};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::clock::Clock;
use crate::domain::{ServerId, Timestamp};
use crate::random::Random;
use crate::storage::{Lease, LeaseStorage, Leases, Presence, SHARD_COUNT, StorageError, Version};

/// How long after a server's entry has run out the others remove it. By then it
/// has run out by every server's clock.
const LEFTOVER_AFTER: Duration = Duration::from_secs(60);

/// The most entries of crashed servers that one refresh removes.
const LEFTOVERS_PER_REFRESH: usize = 10;

/// How often a server that was told to stop looks whether the others have taken
/// its shards. It goes on for this long after the last one is gone, so that the
/// new holder has time for its first poll.
const HANDOVER_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The shards that this server polls.
///
/// Every server keeps an entry in a list of running servers. From that list,
/// each works out how many shards every server should have. All of them apply
/// the same rules to the same list, so nobody has to coordinate them:
///
/// - A server takes every shard that is free, even beyond its own quota. A
///   shard is therefore never left alone to keep the numbers even.
/// - A server below its quota takes shards from servers above theirs. The
///   previous holder goes on polling until it notices, so there is no gap.
/// - A server never gives up a shard in the hope that another will take it. To
///   stop, it leaves the list, which makes its quota zero, and goes on polling
///   until the others have taken its shards.
/// - A server that has just started has to prove itself first, see [`quotas`].
///
/// A server that crashes stops renewing its entry and its leases, and they run
/// out together.
pub struct ShardLeases {
    storage: LeaseStorage,
    /// New for every process, so that a restarted server does not mistake its
    /// predecessor's leases for its own.
    id: ServerId,
    since: Timestamp,
    lease_length: Duration,
    /// Always [`SHARD_COUNT`], except in a test.
    shard_count: u32,
    held: BTreeMap<u32, HeldLease>,
    /// The version of this server's entry in the list of running servers.
    entry: Option<Version>,
    next_refresh: Instant,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
}

/// The shards that a server holds, each with the end of its lease.
#[derive(Debug, Default)]
pub struct HeldShards(BTreeMap<u32, Timestamp>);

impl HeldShards {
    /// Those whose lease has not run out.
    pub fn at(&self, now: Timestamp) -> BTreeSet<u32> {
        self.0
            .iter()
            .filter(|(_, until)| now < **until)
            .map(|(shard, _)| *shard)
            .collect()
    }

    /// When the first of those leases runs out.
    pub fn next_end(&self, now: Timestamp) -> Option<Timestamp> {
        self.0.values().filter(|until| now < **until).min().copied()
    }
}

#[derive(Clone)]
struct HeldLease {
    until: Timestamp,
    version: Version,
}

/// A shard to lease, with the version of its present lease if it has one.
type Wanted = (u32, Option<Version>);

impl ShardLeases {
    pub fn new(
        storage: LeaseStorage,
        lease_length: Duration,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
    ) -> Self {
        Self {
            storage,
            id: random.id(),
            since: clock.now(),
            lease_length,
            shard_count: SHARD_COUNT,
            held: BTreeMap::new(),
            entry: None,
            next_refresh: Instant::now(),
            clock,
            random,
        }
    }

    #[cfg(feature = "try-it")]
    pub fn id(&self) -> &ServerId {
        &self.id
    }

    /// Keeps the leases until `stop` is cancelled, and then hands the shards over
    /// to the other servers. Announces in `held` what this server holds, and
    /// drops it when this server has to stop polling.
    pub async fn run(mut self, held: watch::Sender<HeldShards>, stop: &CancellationToken) {
        while !stop.is_cancelled() {
            // Is not interrupted, because an unfinished write could leave a
            // lease that this server does not know it has to give up.
            self.refresh_if_due().await;
            held.send_replace(self.held());
            let next_refresh = tokio::time::sleep_until(self.next_refresh);
            stop.run_until_cancelled(next_refresh).await;
        }
        // For the last time, so the others have a whole lease length to take the
        // shards, and this server stops when that has passed at the latest.
        self.next_refresh = Instant::now();
        self.refresh_if_due().await;
        while self.hand_over().await {
            held.send_replace(self.held());
            tokio::time::sleep(HANDOVER_CHECK_INTERVAL).await;
        }
        tracing::info!(not_taken = self.held.len(), "handed over the shards");
        drop(held);
        self.release().await;
    }

    /// Leaves the list of running servers, and finds out which shards the others
    /// have taken since. Returns whether this server has to go on polling.
    async fn hand_over(&mut self) -> bool {
        if self.held().at(self.clock.now()).is_empty() {
            return false;
        }
        let stored = match self.storage.list().await {
            Ok(stored) => stored,
            Err(error) => {
                tracing::warn!(%error, "could not read the shard leases");
                return true;
            }
        };
        let now = self.clock.now();
        let mut others = stored.servers.iter().filter(|(id, _)| **id != self.id);
        if !others.any(|(_, other)| now < other.presence.until) {
            return false;
        }
        if let Some(entry) = stored.servers.get(&self.id)
            && let Err(error) = self.storage.delete_server(&self.id, &entry.version).await
        {
            tracing::warn!(%error, "could not remove this server's entry");
        }
        self.held.retain(|shard, _| {
            let current = stored.shards.get(shard);
            current.is_some_and(|current| current.lease.owner == self.id)
        });
        true
    }

    fn held(&self) -> HeldShards {
        let held = self.held.iter();
        HeldShards(held.map(|(shard, lease)| (*shard, lease.until)).collect())
    }

    /// Renews leases and takes more shards if it should, about three times per
    /// lease length, so one refresh can fail without a lease running out.
    async fn refresh_if_due(&mut self) {
        let started = Instant::now();
        if started < self.next_refresh {
            return;
        }
        self.next_refresh = started + self.random.around(self.lease_length / 3);
        match self.refresh(self.clock.now()).await {
            Ok(false) => {}
            Ok(true) => {
                tracing::info!(
                    shards = in_ranges(self.held.keys().copied()),
                    count = self.held.len(),
                    "the shards of this server changed"
                );
            }
            Err(error) => tracing::warn!(%error, "could not read the shard leases"),
        }
    }

    /// Returns whether this server holds other shards than before.
    async fn refresh(&mut self, now: Timestamp) -> Result<bool, StorageError> {
        let stored = self.storage.list().await?;
        let wanted = self.choose(&stored, now);
        let entry = stored.servers.get(&self.id).map(|entry| &entry.version);

        // Leases are counted from before the request, so this server never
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
        let put_entry = self.storage.put_server(&self.id, &presence, entry);
        let put_shards = join_all(
            wanted
                .iter()
                .map(|(shard, version)| self.storage.put_shard(*shard, &lease, version.as_ref())),
        );
        let remove_leftovers = self.remove_leftovers(&stored, now);
        let (entry_result, shard_results, ()) =
            join3(put_entry, put_shards, remove_leftovers).await;

        match entry_result {
            Ok(version) => self.entry = Some(version),
            // The next refresh reads what the table has and tries again.
            Err(error) => tracing::warn!(%error, "could not renew this server's entry"),
        }
        let mut held = BTreeMap::new();
        for ((shard, _), result) in wanted.into_iter().zip(shard_results) {
            match result {
                Ok(version) => {
                    held.insert(shard, HeldLease { until, version });
                }
                // Another server was faster.
                Err(StorageError::Conflict) => {}
                Err(error) => {
                    tracing::warn!(shard, %error, "could not write a shard lease");
                    // An earlier lease on the shard still counts until it ends.
                    if let Some(previous) = self.held.get(&shard) {
                        held.insert(shard, previous.clone());
                    }
                }
            }
        }
        let has_changed = !held.keys().eq(self.held.keys());
        self.held = held;
        Ok(has_changed)
    }

    /// The shards to lease or keep, going by what is in the table.
    fn choose(&self, stored: &Leases, now: Timestamp) -> Vec<Wanted> {
        let others = stored
            .servers
            .iter()
            .filter(|(id, other)| **id != self.id && now < other.presence.until)
            .map(|(id, other)| (id, other.presence.since));
        let running = others.chain([(&self.id, self.since)]).collect();
        let quotas = quotas(self.shard_count, &running, now, self.lease_length);

        // The table decides who holds a shard. It may say that this server
        // lost one, or that a write whose answer was lost did succeed.
        let (mut wanted, mut free) = (Vec::new(), Vec::new());
        let mut of_others: BTreeMap<&ServerId, Vec<Wanted>> = BTreeMap::new();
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
            // Random, so that servers do not all try to take the same ones.
            self.random.shuffle(&mut shards);
            surplus.extend(shards.into_iter().skip(quota));
        }
        self.random.shuffle(&mut surplus);
        let room = quota.saturating_sub(wanted.len());
        wanted.extend(surplus.into_iter().take(room));
        wanted
    }

    /// Removes the entries of servers that crashed. They have no effect any
    /// more, but every refresh of every server has to read them.
    async fn remove_leftovers(&self, stored: &Leases, now: Timestamp) {
        let mut leftovers: Vec<_> = stored
            .servers
            .iter()
            .filter(|(id, other)| {
                **id != self.id && other.presence.until.plus(LEFTOVER_AFTER) <= now
            })
            .collect();
        self.random.shuffle(&mut leftovers);
        let deletes = leftovers
            .into_iter()
            .take(LEFTOVERS_PER_REFRESH)
            .map(|(id, other)| self.storage.delete_server(id, &other.version));
        for error in join_all(deletes).await.into_iter().filter_map(Result::err) {
            // Usually another server has done it already.
            tracing::debug!(%error, "could not remove the entry of a crashed server");
        }
    }

    /// Gives up the shards that nobody has taken and leaves the list of running
    /// servers. Whatever fails here runs out by itself.
    async fn release(&mut self) {
        let held = std::mem::take(&mut self.held);
        let entry = self.entry.take();
        let delete_shards = join_all(
            held.iter()
                .map(|(shard, lease)| self.storage.delete_shard(*shard, &lease.version)),
        );
        let delete_entry = async {
            match &entry {
                Some(version) => self.storage.delete_server(&self.id, version).await,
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

/// How many shards each server should have. The quotas add up to `shards` and
/// differ by one at most. With more servers than shards, some get none.
///
/// A server counts once it has run for `probation`. Otherwise one that crashes
/// again and again, soon after each start, would keep taking shards with it.
/// Servers that started within that time of the oldest one also count, so
/// that a new fleet divides the shards from the beginning.
fn quotas<'a>(
    shards: u32,
    running: &BTreeMap<&'a ServerId, Timestamp>,
    now: Timestamp,
    probation: Duration,
) -> BTreeMap<&'a ServerId, usize> {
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

/// Text such as `0-84, 90`, which stays short with every shard in it.
fn in_ranges(shards: impl Iterator<Item = u32>) -> String {
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for shard in shards {
        match ranges.last_mut() {
            Some((_, last)) if *last + 1 == shard => *last = shard,
            _ => ranges.push((shard, shard)),
        }
    }
    let ranges = ranges.into_iter().map(|(first, last)| {
        if first == last {
            first.to_string()
        } else {
            format!("{first}-{last}")
        }
    });
    ranges.collect::<Vec<_>>().join(", ")
}

#[cfg(test)]
mod tests {
    use kv::MemoryStore;
    use tokio::task::JoinHandle;

    use super::*;
    use crate::clock::TokioClock;
    use crate::storage::{Trouble, TroubledStore, table_schema};
    use crate::test_support::seconds;

    const LEASE: Duration = Duration::from_secs(15);

    /// Fewer than in production, so that the expected shares are easy to check.
    const SHARDS: u32 = 16;

    struct Fixture {
        store: Arc<MemoryStore>,
        clock: Arc<TokioClock>,
        random: Arc<Random>,
    }

    #[test]
    fn shards_are_logged_in_ranges() {
        assert_eq!(in_ranges(0..256), "0-255");
        assert_eq!(in_ranges([1, 3, 4, 5, 9].into_iter()), "1, 3-5, 9");
        assert_eq!(in_ranges(std::iter::empty()), "");
        // As many ranges as there can be.
        assert!(in_ranges((0..256).step_by(2)).len() < 650);
    }

    impl Fixture {
        fn new() -> Self {
            Self {
                store: Arc::new(MemoryStore::new(table_schema("test"))),
                clock: Arc::new(TokioClock::starting_at(seconds(0))),
                random: Arc::new(Random::from_seed(1)),
            }
        }

        fn server(&self) -> ShardLeases {
            let leases = ShardLeases::new(
                LeaseStorage::new(self.store.clone()),
                LEASE,
                self.clock.clone(),
                self.random.clone(),
            );
            ShardLeases {
                shard_count: SHARDS,
                ..leases
            }
        }
    }

    /// Lets the servers run for some time. Returns the longest time that any
    /// shard went without a holder, in seconds.
    async fn run(servers: &mut [ShardLeases], time: Duration) -> u64 {
        let mut gaps = Gaps::default();
        for _ in 0..time.as_secs() {
            for server in servers.iter_mut() {
                server.refresh_if_due().await;
            }
            gaps.observe(&*servers);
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
        fn observe<'a>(&mut self, servers: impl IntoIterator<Item = &'a ShardLeases>) {
            let all: BTreeSet<_> = servers.into_iter().flat_map(held_now).collect();
            for shard in 0..SHARDS {
                let gap = self.current.entry(shard).or_default();
                *gap = if all.contains(&shard) { 0 } else { *gap + 1 };
                self.longest = self.longest.max(*gap);
            }
        }
    }

    fn held_now(server: &ShardLeases) -> BTreeSet<u32> {
        server.held().at(server.clock.now())
    }

    fn all_held(servers: &[ShardLeases]) -> Vec<u32> {
        let mut all: Vec<_> = servers.iter().flat_map(held_now).collect();
        all.sort();
        all
    }

    /// Checks that every shard has one holder and returns how many each server
    /// has, largest first.
    fn shares(servers: &[ShardLeases]) -> Vec<usize> {
        let count = servers[0].shard_count;
        assert_eq!(all_held(servers), (0..count).collect::<Vec<_>>());
        let mut shares: Vec<_> = servers
            .iter()
            .map(|server| held_now(server).len())
            .collect();
        shares.sort_by(|a, b| b.cmp(a));
        shares
    }

    /// Until a server's probation has ended and all have refreshed twice.
    const JOIN: Duration = Duration::from_secs(15 + 12);

    #[test]
    fn quotas_add_up_and_differ_by_one_at_most() {
        for shards in [1, 16, 32] {
            for servers in 1..=40 {
                let ids: Vec<ServerId> = (0..servers).map(|id| format!("{id:02}").into()).collect();
                let running = ids.iter().map(|id| (id, seconds(0))).collect();
                let quotas = quotas(shards, &running, seconds(0), LEASE);
                assert_eq!(quotas.len(), servers);
                assert_eq!(quotas.values().sum::<usize>(), shards as usize);
                let (most, least) = (quotas.values().max(), quotas.values().min());
                assert!(most.unwrap() - least.unwrap() <= 1, "{quotas:?}");
            }
        }
    }

    #[test]
    fn a_server_counts_once_it_has_run_for_a_while() {
        let counted = |running: &[(&'static str, i64)], now| {
            let running: Vec<(ServerId, _)> = running
                .iter()
                .map(|(id, at)| (id.to_string().into(), seconds(*at)))
                .collect();
            let running = running.iter().map(|(id, at)| (id, *at)).collect();
            let quotas = quotas(16, &running, seconds(now), LEASE);
            quotas
                .into_keys()
                .map(ServerId::to_string)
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
    async fn a_server_on_its_own_holds_every_shard() {
        let mut servers = [Fixture::new().server()];
        servers[0].refresh_if_due().await;
        assert_eq!(shares(&servers), [16]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_server_gets_its_share_without_a_gap() {
        let fixture = Fixture::new();
        let mut servers = vec![fixture.server()];
        run(&mut servers, Duration::from_secs(30)).await;
        for expected in [vec![8, 8], vec![6, 5, 5], vec![4; 4], vec![4, 3, 3, 3, 3]] {
            servers.push(fixture.server());
            assert_eq!(run(&mut servers, JOIN).await, 0);
            assert_eq!(shares(&servers), expected);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn servers_that_start_together_share_from_the_beginning() {
        let fixture = Fixture::new();
        let mut servers: Vec<_> = (0..4).map(|_| fixture.server()).collect();
        assert_eq!(run(&mut servers, Duration::from_secs(12)).await, 0);
        assert_eq!(shares(&servers), [4; 4]);
    }

    #[tokio::test(start_paused = true)]
    async fn shards_stay_where_they_are_while_nothing_changes() {
        let fixture = Fixture::new();
        let mut servers = [fixture.server(), fixture.server(), fixture.server()];
        run(&mut servers, Duration::from_secs(30)).await;
        assert_eq!(shares(&servers), [6, 5, 5]);
        let held = |servers: &[ShardLeases]| servers.iter().map(held_now).collect::<Vec<_>>();
        let before = held(&servers);
        for _ in 0..100 {
            run(&mut servers, Duration::from_secs(1)).await;
            assert_eq!(held(&servers), before);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_renewal_does_not_count_as_a_change() {
        let fixture = Fixture::new();
        let store = Arc::new(TroubledStore::new(fixture.store.clone()));
        let mut server = ShardLeases {
            storage: LeaseStorage::new(store.clone()),
            ..fixture.server()
        };
        let now = fixture.clock.now();
        assert_eq!(server.refresh(now).await, Ok(true));
        assert_eq!(server.refresh(now).await, Ok(false));
        store.set(Trouble::PutsFail);
        assert_eq!(server.refresh(now).await, Ok(false));
        assert_eq!(held_now(&server).len(), 16);
    }

    #[tokio::test(start_paused = true)]
    async fn the_others_take_over_after_a_crash() {
        let fixture = Fixture::new();
        let mut servers = vec![fixture.server(), fixture.server(), fixture.server()];
        run(&mut servers, Duration::from_secs(30)).await;
        let slow = servers.remove(1);
        // Until the leases have run out, and then one refresh.
        let gap = run(&mut servers, LEASE + Duration::from_secs(12)).await;
        assert!((10..=21).contains(&gap), "{gap} s");
        assert_eq!(shares(&servers), [8, 8]);

        // The server was only slow. It finds out that it lost its shards, and
        // gets a share again.
        assert!(held_now(&slow).is_empty());
        servers.push(slow);
        assert_eq!(run(&mut servers, Duration::from_secs(12)).await, 0);
        assert_eq!(shares(&servers), [6, 5, 5]);
    }

    /// A server that runs on its own, as it does in production.
    struct Running {
        held: watch::Receiver<HeldShards>,
        stop: CancellationToken,
        task: JoinHandle<()>,
    }

    impl Running {
        fn start(server: ShardLeases) -> Self {
            let (sender, held) = watch::channel(HeldShards::default());
            let stop = CancellationToken::new();
            let stopped = stop.clone();
            let task = tokio::spawn(async move { server.run(sender, &stopped).await });
            Self { held, stop, task }
        }

        /// The shards that the dispatcher would poll.
        fn polled(&self, now: Timestamp) -> BTreeSet<u32> {
            match self.held.has_changed() {
                Ok(_) => self.held.borrow().at(now),
                Err(_) => BTreeSet::new(),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_planned_stop_leaves_no_shard_without_a_holder() {
        for (seed, stops) in (0..30).flat_map(|seed| [(seed, 1), (seed, 2)]) {
            let mut fixture = Fixture::new();
            fixture.random = Arc::new(Random::from_seed(seed));
            let servers = [(); 3].map(|()| Running::start(fixture.server()));
            tokio::time::sleep(Duration::from_secs(30)).await;
            let (stopping, staying) = servers.split_at(stops);
            for server in stopping {
                server.stop.cancel();
            }
            for tenth in 0..120 {
                let now = fixture.clock.now();
                let polled = servers.iter().flat_map(|server| server.polled(now));
                let polled: BTreeSet<_> = polled.collect();
                assert_eq!(polled.len(), 16, "seed {seed}, after {tenth} tenths");
                tokio::time::sleep(Duration::from_millis(100)).await;
                // The next refresh of the others, and one more check.
                let has_ended = stopping.iter().all(|server| server.task.is_finished());
                assert!(has_ended || tenth < 80, "seed {seed}");
            }
            let now = fixture.clock.now();
            let shares = staying.iter().map(|server| server.polled(now).len());
            assert!(shares.into_iter().all(|share| share == 16 / staying.len()));
            for server in staying {
                server.task.abort();
            }
        }
    }

    /// The leases are renewed when a server is told to stop, because the rest of
    /// their time could be too short for a second try.
    #[tokio::test(start_paused = true)]
    async fn a_planned_stop_leaves_no_gap_if_the_others_fail_at_first() {
        for seed in 0..30 {
            let mut fixture = Fixture::new();
            fixture.random = Arc::new(Random::from_seed(seed));
            let store = Arc::new(TroubledStore::new(fixture.store.clone()));
            let staying = Running::start(ShardLeases {
                storage: LeaseStorage::new(store.clone()),
                ..fixture.server()
            });
            let stopping = Running::start(fixture.server());
            // At any time between two refreshes.
            tokio::time::sleep(Duration::from_millis(30_000 + 200 * seed)).await;
            let handed_over = stopping.polled(fixture.clock.now());
            assert_eq!(handed_over.len(), 8);
            store.set(Trouble::PutsFail);
            stopping.stop.cancel();
            for tenth in 0..150 {
                if tenth == 55 {
                    store.set(Trouble::None);
                }
                let now = fixture.clock.now();
                let polled = &staying.polled(now) | &stopping.polled(now);
                assert!(
                    polled.is_superset(&handed_over),
                    "seed {seed}, after {tenth} tenths"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(stopping.task.is_finished());
            staying.task.abort();
        }
    }

    /// Without anybody to hand over to, waiting would be in vain.
    #[tokio::test(start_paused = true)]
    async fn servers_that_all_stop_do_not_wait_for_each_other() {
        for count in 1..=3 {
            let fixture = Fixture::new();
            let servers: Vec<_> = (0..count)
                .map(|_| Running::start(fixture.server()))
                .collect();
            tokio::time::sleep(Duration::from_secs(30)).await;
            for server in &servers {
                server.stop.cancel();
            }
            for server in servers {
                let end = tokio::time::timeout(Duration::from_secs(2), server.task);
                end.await.unwrap().unwrap();
            }
            let left = LeaseStorage::new(fixture.store.clone()).list().await;
            assert_eq!(left.unwrap(), Leases::default(), "{count} servers");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_server_that_cannot_hand_over_stops_when_its_leases_run_out() {
        let fixture = Fixture::new();
        let store = Arc::new(TroubledStore::new(fixture.store.clone()));
        let cut_off = Running::start(ShardLeases {
            storage: LeaseStorage::new(store.clone()),
            ..fixture.server()
        });
        let other = Running::start(fixture.server());
        tokio::time::sleep(Duration::from_secs(30)).await;
        store.set(Trouble::QueriesFail);
        cut_off.stop.cancel();
        let end = tokio::time::timeout(LEASE + Duration::from_secs(1), cut_off.task);
        end.await.unwrap().unwrap();
        tokio::time::sleep(Duration::from_secs(6)).await;
        assert_eq!(other.polled(fixture.clock.now()).len(), 16);
    }

    /// A server that crashes soon after every start, each time with a new ID,
    /// must not cost the others a single shard.
    #[tokio::test(start_paused = true)]
    async fn a_server_that_keeps_crashing_takes_no_shards_along() {
        for every in [1, 2, 4, 7, 10, 14] {
            for seed in 0..10 {
                let mut fixture = Fixture::new();
                fixture.random = Arc::new(Random::from_seed(seed));
                let mut servers = vec![fixture.server(), fixture.server(), fixture.server()];
                run(&mut servers, Duration::from_secs(30)).await;
                for _ in 0..300 / every {
                    // The last one is replaced without having released anything.
                    servers.truncate(3);
                    servers.push(fixture.server());
                    let gap = run(&mut servers, Duration::from_secs(every)).await;
                    assert_eq!(gap, 0, "restarted every {every} s, seed {seed}");
                }
            }
        }
    }

    /// Whatever the servers do, a shard waits no longer than it takes a lease
    /// to run out and the next server to notice.
    #[tokio::test(start_paused = true)]
    async fn no_shard_waits_longer_than_after_one_crash() {
        for seed in 0..100 {
            let mut fixture = Fixture::new();
            fixture.random = Arc::new(Random::from_seed(seed));
            // One that never stops, so that somebody is there to take over.
            let mut servers = vec![fixture.server()];
            let mut stopping: Vec<ShardLeases> = Vec::new();
            let mut gaps = Gaps::default();
            for _ in 0..600 {
                if fixture.random.fraction() < 0.1 {
                    servers.push(fixture.server());
                }
                if servers.len() > 1 && fixture.random.fraction() < 0.1 {
                    let last = servers.len() - 1;
                    let index = 1 + (fixture.random.fraction() * last as f64) as usize;
                    let mut stopped = servers.remove(index);
                    if fixture.random.fraction() < 0.5 {
                        stopped.refresh(fixture.clock.now()).await.unwrap();
                        stopping.push(stopped);
                    }
                }
                for mut server in std::mem::take(&mut stopping) {
                    if server.hand_over().await {
                        stopping.push(server);
                    } else {
                        server.release().await;
                    }
                }
                for server in &mut servers {
                    server.refresh_if_due().await;
                }
                gaps.observe(servers.iter().chain(&stopping));
                tokio::time::advance(Duration::from_secs(1)).await;
            }
            assert!(gaps.longest <= 21, "{} s, seed {seed}", gaps.longest);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_entries_of_crashed_servers_are_removed() {
        let fixture = Fixture::new();
        for _ in 0..50 {
            fixture.server().refresh_if_due().await;
        }
        let storage = LeaseStorage::new(fixture.store.clone());
        assert_eq!(storage.list().await.unwrap().servers.len(), 50);

        let mut servers = vec![fixture.server(), fixture.server()];
        run(&mut servers, Duration::from_secs(60)).await;
        assert_eq!(storage.list().await.unwrap().servers.len(), 52);
        run(&mut servers, Duration::from_secs(45)).await;
        assert_eq!(storage.list().await.unwrap().servers.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn with_more_servers_than_shards_some_have_none() {
        let fixture = Fixture::new();
        let mut servers: Vec<_> = (0..20).map(|_| fixture.server()).collect();
        run(&mut servers, Duration::from_secs(60)).await;
        assert_eq!(shares(&servers), [vec![1; 16], vec![0; 4]].concat());
    }

    /// The first of the two deployments that add shards. Old servers do not
    /// know about the new shards, and must not be left alone with the old ones.
    #[tokio::test(start_paused = true)]
    async fn shards_in_use_have_a_holder_while_more_are_being_added() {
        let fixture = Fixture::new();
        let mut servers = vec![fixture.server(), fixture.server(), fixture.server()];
        run(&mut servers, Duration::from_secs(30)).await;
        for index in 0..servers.len() {
            let mut added = fixture.server();
            added.shard_count = 2 * SHARDS;
            let mut stopping = std::mem::replace(&mut servers[index], added);
            // Only counts the shards that old servers know.
            let mut gaps = Gaps::default();
            for _ in 0..JOIN.as_secs() {
                if !stopping.hand_over().await {
                    stopping.release().await;
                }
                run(&mut servers, Duration::from_secs(1)).await;
                gaps.observe(servers.iter().chain([&stopping]));
            }
            // The new servers have enough shards by their own count, so some
            // wait until the lease of the one that stops has run out.
            assert!(gaps.longest <= 6, "{} s", gaps.longest);
        }
        run(&mut servers, JOIN).await;
        assert_eq!(shares(&servers), [11, 11, 10]);
    }
}
