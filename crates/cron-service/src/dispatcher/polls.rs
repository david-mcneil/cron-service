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
use kv::Cursor;
use tokio::time::Instant;

use super::backlog::Backlog;
use crate::clock::Clock;
use crate::domain::Timestamp;
use crate::metrics::{Metrics, PollResult};
use crate::random::Random;
use crate::storage::{DuePage, DueSchedule, ScheduleStorage, StorageError};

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
pub struct Polls {
    schedules: Arc<ScheduleStorage>,
    interval: Duration,
    limit: usize,
    clock: Arc<dyn Clock>,
    random: Arc<Random>,
    metrics: Metrics,
    shards: BTreeMap<u32, Shard>,
    in_progress: FuturesUnordered<BoxFuture<'static, Finished>>,
}

/// How far the polls of one shard have got. They go through it page by page,
/// and start again at the front once they have reached the end of what they
/// look for.
struct Shard {
    /// Where the next poll starts, or `None` for the front.
    next: Option<Cursor>,
    /// When the schedule at the front was due, as of the last poll there.
    front: Option<Timestamp>,
    /// How long that schedule had been due at the start of the last poll.
    front_age: Duration,
    timing: Timing,
}

enum Timing {
    InProgress,
    /// The next poll comes at `usual`, or at `sooner` if there is more to find.
    Waiting {
        usual: Instant,
        sooner: Instant,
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
            shards: BTreeMap::new(),
            in_progress: FuturesUnordered::new(),
        }
    }

    /// Starts the polls whose time has come. A shard that is new in `held` is
    /// polled at once, and one that has left it no more.
    pub fn start_due(&mut self, held: &BTreeSet<u32>, backlog: &mut Backlog) {
        // One whose poll is in progress stays until that has finished, so that
        // a shard that comes back meanwhile does not get a second one.
        self.shards.retain(|shard, state| {
            held.contains(shard) || matches!(state.timing, Timing::InProgress)
        });
        self.show_oldest_due();
        let now = Instant::now();
        for shard in held {
            let state = self.shards.entry(*shard).or_insert_with(|| Shard {
                next: None,
                front: None,
                front_age: Duration::ZERO,
                timing: Timing::Waiting {
                    usual: now,
                    sooner: now,
                },
            });
            if state.next_poll(*shard, backlog).is_none_or(|at| at > now) {
                continue;
            }
            state.timing = Timing::InProgress;
            backlog.prepare_for_poll(*shard);

            let (shard, limit, cursor) = (*shard, self.limit, state.next.clone());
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
    }

    /// When the next poll has to start, unless `backlog` changes.
    pub fn next_start(&self, backlog: &Backlog) -> Option<Instant> {
        self.shards
            .iter()
            .filter_map(|(shard, state)| state.next_poll(*shard, backlog))
            .min()
    }

    /// Waits for a poll to finish and returns what it found. Returns `None` if
    /// no poll is in progress. Nothing is lost if this is dropped early.
    pub async fn next_finished(&mut self) -> Option<Vec<DueSchedule>> {
        let Finished {
            shard,
            started,
            result,
        } = self.in_progress.next().await?;
        let pause = self.random.around(self.interval);
        let now = Instant::now();
        let usual = now + pause;
        let state = self.shards.get_mut(&shard)?;
        let found = match result {
            Ok(page) => {
                self.metrics.poll(PollResult::Ok);
                if state.next.is_none() {
                    state.front = page.schedules.first().map(|due| due.due_at);
                }
                state.next = page.next;
                state.timing = Timing::Waiting {
                    usual,
                    sooner: now + pause / CATCH_UP_FACTOR,
                };
                page.schedules
            }
            Err(error) => {
                self.metrics.poll(PollResult::Error);
                tracing::warn!(shard, %error, "could not poll a shard");
                // A store in trouble does not get more polls than usual.
                state.timing = Timing::Waiting {
                    usual,
                    sooner: usual,
                };
                Vec::new()
            }
        };
        // If a poll fails, what it found last time keeps getting older.
        state.front_age = state
            .front
            .map_or(Duration::ZERO, |due_at| started.since(due_at));
        self.show_oldest_due();
        Some(found)
    }

    /// Also has to be called when shards leave. Otherwise a server that has
    /// lost them all would show the age of an event for ever.
    fn show_oldest_due(&self) {
        let oldest = self.shards.values().map(|state| state.front_age).max();
        self.metrics.oldest_due(oldest.unwrap_or_default());
    }
}

impl Shard {
    /// `None` while a poll is in progress.
    ///
    /// The next poll comes sooner if there is more to find. Whether the work on
    /// what was found succeeds makes no difference, so failures never lead to
    /// more polls.
    fn next_poll(&self, shard: u32, backlog: &Backlog) -> Option<Instant> {
        match self.timing {
            Timing::InProgress => None,
            Timing::Waiting { sooner, .. } if self.next.is_some() || backlog.has_run_dry(shard) => {
                Some(sooner)
            }
            Timing::Waiting { usual, .. } => Some(usual),
        }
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
        let mut backlog = Backlog::new(Limits {
            slots_per_tenant: 1,
            slots_per_target: 1,
            slots_per_host: 1,
            waiting: 1,
        });
        let shows = |age: &str| {
            let line = format!("cron_oldest_due_seconds {age}\n");
            metrics.render().unwrap().contains(&line)
        };

        polls.start_due(&(0..SHARD_COUNT).collect(), &mut backlog);
        while polls.next_finished().await.is_some() {}
        assert!(shows("60"));
        polls.start_due(&BTreeSet::new(), &mut backlog);
        assert!(shows("0"));
    }
}
