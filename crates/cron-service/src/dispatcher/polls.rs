//! Polls the due index, which lists schedules by the time at which a server has
//! to look at them next.
//!
//! The index is split into parts, called shards, and a poll is one query for
//! what is due in one shard. This file decides when each shard is polled next
//! and where that poll goes on. What happens to the schedules that it finds is
//! up to the rest of the dispatcher.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::future::BoxFuture;
use futures_util::stream::FuturesUnordered;
use tokio::time::Instant;

use super::backlog::Backlog;
use crate::clock::Clock;
use crate::domain::Timestamp;
use crate::metrics::{Metrics, PollResult};
use crate::random::Random;
use crate::storage::{Cursor, DueItem, DuePage, ScheduleStorage, StorageError};

/// How much sooner than usual the next poll comes while there is more to find
/// than the last one returned.
const CATCH_UP_FACTOR: u32 = 10;

/// How far ahead polls look, in poll intervals. One interval is not enough,
/// because polls vary in timing and take a while, and an index can lag.
const LOOK_AHEAD: u32 = 2;

/// Polls the shards that this server holds.
///
/// Each shard has its own timing, and at most one poll in progress. One that
/// is slow or fails therefore holds up nothing in the others.
///
/// A server asks what to poll next thousands of times per second and can hold
/// hundreds of shards, so the answer does not go through all of them.
pub struct Polls {
    schedules: Arc<ScheduleStorage>,
    interval: Duration,
    limit: usize,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
    metrics: Metrics,
    held: BTreeSet<u32>,
    /// Those that are held, and those that were and whose poll is in progress.
    shards: BTreeMap<u32, Shard>,
    /// When the next poll starts of each shard that has none in progress.
    starts: BTreeSet<(Instant, u32)>,
    in_progress: FuturesUnordered<BoxFuture<'static, Finished>>,
}

/// How far the polls of one shard have got. They go through it page by page,
/// and start again at the front once they have reached the end of what they
/// look for.
struct Shard {
    /// Where the next poll starts, or `None` for the front.
    next: Option<Cursor>,
    /// When the first schedule that waits was due, as of the last poll that looked for
    /// it. Those before it are being delivered.
    first_waiting: Option<Timestamp>,
    /// How long that schedule had been due at the start of the last poll.
    waited: Duration,
    timing: Timing,
}

enum Timing {
    InProgress,
    Waiting {
        /// When the next poll starts.
        next: Instant,
        /// When it can start if the backlog needs more before that. Whether the
        /// work on what was found succeeds makes no difference, so failures
        /// never lead to more polls.
        earliest: Instant,
    },
}

struct Finished {
    shard: u32,
    started: Timestamp,
    result: Result<DuePage, StorageError>,
}

impl Polls {
    pub fn new(
        schedules: Arc<ScheduleStorage>,
        interval: Duration,
        limit: usize,
        clock: Arc<dyn Clock>,
        random: Arc<Random>,
        metrics: Metrics,
    ) -> Self {
        Self {
            schedules,
            interval,
            limit,
            clock,
            random,
            metrics,
            held: BTreeSet::new(),
            shards: BTreeMap::new(),
            starts: BTreeSet::new(),
            in_progress: FuturesUnordered::new(),
        }
    }

    /// Says which shards this server holds from now on. One that is new is polled
    /// at once, and one that is missing no more.
    pub fn hold(&mut self, held: BTreeSet<u32>) {
        self.held = held;
        // One whose poll is in progress stays until that has finished, so that
        // a shard that comes back meanwhile does not get a second one.
        self.shards.retain(|shard, state| {
            self.held.contains(shard) || matches!(state.timing, Timing::InProgress)
        });
        self.starts.retain(|(_, shard)| self.held.contains(shard));
        let now = Instant::now();
        for shard in &self.held {
            self.shards.entry(*shard).or_insert_with(|| {
                self.starts.insert((now, *shard));
                Shard {
                    next: None,
                    first_waiting: None,
                    waited: Duration::ZERO,
                    timing: Timing::Waiting {
                        next: now,
                        earliest: now,
                    },
                }
            });
        }
        self.show_oldest_due();
    }

    /// Starts the polls whose time has come.
    pub fn start_due(&mut self, backlog: &mut Backlog) {
        let now = Instant::now();
        let usual = self.starts.iter().copied();
        let mut due: BTreeSet<_> = usual.take_while(|(at, _)| *at <= now).collect();
        due.extend(self.starts_if_dry(backlog).filter(|(at, _)| *at <= now));
        for (_, shard) in due {
            self.start(shard, backlog);
        }
    }

    /// Starts the next poll of a shard, which goes on where the last one
    /// stopped. It also looks for what comes due soon, so that those events are
    /// in the backlog when their time comes.
    fn start(&mut self, shard: u32, backlog: &mut Backlog) {
        let Some(state) = self.shards.get_mut(&shard) else {
            return;
        };
        let Timing::Waiting { next, .. } = state.timing else {
            return;
        };
        self.starts.remove(&(next, shard));
        state.timing = Timing::InProgress;
        backlog.prepare_for_poll(shard);

        let (limit, cursor) = (self.limit, state.next.clone());
        let schedules = self.schedules.clone();
        let started = self.clock.now();
        let look_ahead = started.plus(self.interval * LOOK_AHEAD);
        self.in_progress.push(Box::pin(async move {
            Finished {
                shard,
                started,
                result: schedules.find_due(shard, look_ahead, limit, cursor).await,
            }
        }));
    }

    /// When the next poll has to start, unless `backlog` changes.
    pub fn next_start(&self, backlog: &Backlog) -> Option<Instant> {
        let usual = self.starts.first().map(|(at, _)| *at);
        let sooner = self.starts_if_dry(backlog).map(|(at, _)| at);
        sooner.chain(usual).min()
    }

    /// When the shards can be polled again of which the backlog has run dry.
    /// Usually there are none.
    fn starts_if_dry(&self, backlog: &Backlog) -> impl Iterator<Item = (Instant, u32)> {
        let dry = backlog.dry_shards();
        dry.filter_map(|shard| match self.shards.get(&shard)?.timing {
            Timing::InProgress => None,
            Timing::Waiting { earliest, .. } => Some((earliest, shard)),
        })
    }

    /// Waits for a poll to finish and returns what it found. Returns `None` if
    /// no poll is in progress. Nothing is lost if this is dropped early. `backlog`
    /// knows which of them wait.
    pub async fn next_finished(&mut self, backlog: &Backlog) -> Option<Vec<DueItem>> {
        let Finished {
            shard,
            started,
            result,
        } = self.in_progress.next().await?;
        let pause = self.random.around(self.interval);
        let now = Instant::now();
        let (usual, sooner) = (now + pause, now + pause / CATCH_UP_FACTOR);
        let state = self.shards.get_mut(&shard)?;
        let (found, next, earliest) = match result {
            Ok(page) => {
                self.metrics.poll(PollResult::Ok);
                // A page can be full of schedules that are being delivered.
                if state.next.is_none() || state.first_waiting.is_none() {
                    let mut found = page.items.iter();
                    let first = found.find(|due| backlog.is_waiting(due));
                    state.first_waiting = first.map(|due| due.due_at);
                }
                state.next = page.next;
                let next = if state.next.is_some() { sooner } else { usual };
                (page.items, next, sooner)
            }
            Err(error) => {
                self.metrics.poll(PollResult::Error);
                tracing::warn!(shard, %error, "could not poll a shard");
                // A store in trouble does not get more polls than usual.
                (Vec::new(), usual, usual)
            }
        };
        state.timing = Timing::Waiting { next, earliest };
        // If a poll fails, what it found last time keeps getting older.
        state.waited = state
            .first_waiting
            .map_or(Duration::ZERO, |due_at| started.since(due_at));
        if self.held.contains(&shard) {
            self.starts.insert((next, shard));
        } else {
            self.shards.remove(&shard);
        }
        self.show_oldest_due();
        Some(found)
    }

    /// Also has to be called when shards leave. Otherwise a server that has
    /// lost them all would show the age of an event for ever.
    fn show_oldest_due(&self) {
        let oldest = self.shards.values().map(|state| state.waited).max();
        self.metrics.oldest_due(oldest.unwrap_or_default());
    }
}

#[cfg(test)]
mod tests {
    use kv::MemoryStore;

    use super::*;
    use crate::clock::TokioClock;
    use crate::dispatcher::backlog::Limits;
    use crate::storage::{SHARD_COUNT, table_schema};
    use crate::test_support::{seconds, test_schedule};

    #[tokio::test(start_paused = true)]
    async fn the_oldest_event_is_forgotten_with_its_shard() {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let schedules = Arc::new(ScheduleStorage::new(store, Duration::from_secs(60)));
        let mut schedule = test_schedule("a");
        schedule.progress = crate::domain::Progress::waiting_until(seconds(0));
        schedules.create(&schedule, seconds(0)).await.unwrap();
        let metrics = Metrics::new().unwrap();
        let mut polls = Polls::new(
            schedules,
            Duration::from_secs(1),
            10,
            Arc::new(TokioClock::starting_at(seconds(60))),
            Arc::new(Random::from_seed(1)),
            metrics.clone(),
        );
        let limits = Limits {
            slots_per_tenant: 1,
            slots_per_target: 1,
            slots_per_host: 1,
            waiting: 1,
        };
        let mut backlog = Backlog::new(limits, Arc::new(Random::from_seed(1)));
        let shows = |age: &str| {
            let line = format!("cron_oldest_due_seconds {age}\n");
            metrics.render().unwrap().contains(&line)
        };

        polls.hold((0..SHARD_COUNT).collect());
        polls.start_due(&mut backlog);
        while polls.next_finished(&backlog).await.is_some() {}
        assert!(shows("60"));
        polls.hold(BTreeSet::new());
        assert!(shows("0"));
    }
}
