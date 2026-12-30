use std::sync::Arc;
use std::time::Duration;

use kv::KvError;
use tokio::sync::{Notify, OwnedSemaphorePermit};
use tokio::time::Instant;

use super::backlog::Started;
use crate::clock::Clock;
use crate::delivery::{Deliver, DeliveryError, HeldSlots};
use crate::domain::{ClaimId, Event, Schedule, State, Timestamp, retry_delay};
use crate::metrics::{AttemptOutcome, Metrics};
use crate::random::Random;
use crate::repository::{
    DueSchedule, RepositoryError, ScheduleRepository, StoredSchedule, pick_shard,
};

/// How often the outcome of a delivery is written before giving up. Losing it
/// means that the event is delivered again.
const RECORD_ATTEMPTS: u32 = 3;

/// How long to leave a schedule alone that cannot be read. It takes a person
/// or another release to change that.
const UNREADABLE_PAUSE: Duration = Duration::from_secs(10 * 60);

/// The part of a server that carries out deliveries. Each call does the work on
/// one schedule. Who gets a turn, and how many run at once, is up to the
/// dispatcher.
pub struct Worker {
    pub schedules: Arc<ScheduleRepository>,
    pub target: Arc<dyn Deliver>,
    pub clock: Arc<dyn Clock>,
    pub random: Arc<Random>,
    pub metrics: Metrics,
    pub delivery_timeout: Duration,
    pub claim_length: Duration,
    /// How long a slot stays occupied after the store has failed.
    pub failure_pause: Duration,
    /// Is told whenever slots have become free.
    pub slots_freed: Arc<Notify>,
}

/// What became of an entry of the due index.
enum Outcome {
    /// It is out of date now. If the schedule needs more work, the index lists
    /// it with another due time.
    Settled,
    /// Nothing has changed, so it has to be handled again.
    Unchanged,
}

impl Worker {
    /// Takes one due schedule through one delivery attempt. The slots stay in
    /// use until the end, and longer if the target needs them longer, see
    /// [`HeldSlots`].
    ///
    /// After a failure of the store, that is a little later. Each slot then
    /// makes only a few calls per pause, so the load on a store in trouble does
    /// not depend on how much is due.
    pub async fn handle(&self, started: Started, server_slot: OwnedSemaphorePermit) {
        let slots = self.hold(server_slot, &started);
        match self.try_handle(&started.due, &slots).await {
            // After a conflict, another server or a caller has changed it.
            Ok(Outcome::Settled) | Err(RepositoryError::Store(KvError::Conflict)) => {
                started.settled();
            }
            Ok(Outcome::Unchanged) => {}
            Err(error @ RepositoryError::Unreadable { .. }) => {
                tracing::error!(%error, "skipped a due schedule");
                started.leave_alone_for(UNREADABLE_PAUSE);
            }
            // The schedule is still in the due index, or will be once the claim
            // runs out, so a later poll finds it again.
            Err(error @ RepositoryError::Store(_)) => {
                tracing::warn!(%error, "could not handle a due schedule");
                tokio::time::sleep(self.random.around(self.failure_pause)).await;
            }
        }
    }

    /// Puts the slots of a delivery together, so that they are counted and
    /// become free as one.
    fn hold(&self, server_slot: OwnedSemaphorePermit, started: &Started) -> HeldSlots {
        self.metrics.slots_in_use.inc();
        let (slots_in_use, freed) = (self.metrics.slots_in_use.clone(), self.slots_freed.clone());
        let when_free = OnDrop(move || {
            slots_in_use.dec();
            freed.notify_one();
        });
        // Rust drops these in order, so the slots are free before anybody is
        // told.
        Arc::new((server_slot, started.slots(), when_free))
    }

    async fn try_handle(
        &self,
        due: &DueSchedule,
        slots: &HeldSlots,
    ) -> Result<Outcome, RepositoryError> {
        let Some(found) = self.schedules.load_due(due).await? else {
            return Ok(Outcome::Settled);
        };
        let Some((claimed, claimed_until)) = self.claim(due, &found).await? else {
            return Ok(Outcome::Settled);
        };

        // The claim may have taken long to write. An attempt that could
        // outlast it might overlap with another server's attempt.
        let now = self.clock.now();
        if now.plus(self.delivery_timeout) > claimed_until {
            self.metrics.attempt(AttemptOutcome::Skipped);
            // The target was not called, so the attempt should not count. This
            // puts back the schedule as it was before the claim.
            self.schedules
                .update(&claimed, found.schedule.progress)
                .await?;
            return Ok(Outcome::Unchanged);
        }
        if claimed.schedule.progress.attempts == 1 {
            self.observe_start(&claimed.schedule, now);
        }
        let started = Instant::now();
        let result = tokio::time::timeout(
            self.delivery_timeout,
            self.target.deliver(&claimed.schedule, slots.clone()),
        )
        .await
        .unwrap_or_else(|_| {
            let message = "the target did not answer in time".to_owned();
            Err(DeliveryError::Temporary(message))
        });
        let took = started.elapsed();
        self.metrics.delivery(took);
        self.record(claimed, claimed_until, result, took).await?;
        Ok(Outcome::Settled)
    }

    /// Claims the schedule for one attempt. Returns `None` if there is nothing
    /// to attempt, because the index was out of date or the event is too old.
    async fn claim(
        &self,
        due: &DueSchedule,
        found: &StoredSchedule,
    ) -> Result<Option<(StoredSchedule, Timestamp)>, RepositoryError> {
        // The schedule was due when it was started. If the clock has been set
        // back a little since then, it still is.
        let now = self.clock.now().max(due.due_at);
        let until = now.plus(self.claim_length);
        let claim_id: ClaimId = self.random.id();
        let event = Event::Claim {
            until,
            claim_id: claim_id.clone(),
        };
        let Ok(next) = found.schedule.apply(event, now) else {
            return Ok(None);
        };
        let claimed = match self.schedules.update(found, next).await {
            Err(RepositoryError::Store(KvError::Unavailable(reason))) => {
                // The claim may have been stored. Walking away from it would
                // use up an attempt without calling the target.
                let current = self.schedules.load_due(due).await?;
                current
                    .filter(|current| has_claim(&current.schedule, &claim_id))
                    .ok_or(KvError::Unavailable(reason))?
            }
            result => result?,
        };
        if claimed.schedule.run_id() != found.schedule.run_id()
            || matches!(claimed.schedule.progress.state, State::Failed { .. })
        {
            self.report_end_without_attempt(&found.schedule, &claimed.schedule, now);
        }
        // A recurring schedule may have a later run that has fired as well.
        // The claim is then for that one.
        let is_claimed = matches!(claimed.schedule.progress.state, State::Delivering { .. });
        Ok(is_claimed.then_some((claimed, until)))
    }

    /// `ended` is the schedule with the run that was given up, and `after` is
    /// what became of it.
    fn report_end_without_attempt(&self, ended: &Schedule, after: &Schedule, now: Timestamp) {
        self.metrics.attempt(AttemptOutcome::Expired);
        if ended.progress.attempts == 0 {
            self.observe_start(ended, now);
        }
        tracing::warn!(
            tenant = %ended.tenant,
            schedule = %ended.name,
            event_id = %ended.run_id(),
            error = after.progress.last_run_error().or(after.progress.last_error.as_deref()),
            "gave up on an event"
        );
    }

    fn observe_start(&self, schedule: &Schedule, now: Timestamp) {
        // The delay of a call that came late is not the service's.
        let expected = schedule.fire_at().max(schedule.created_at);
        self.metrics.start_delay(now.since(expected));
    }

    /// Stores how an attempt went, which `took` this long.
    async fn record(
        &self,
        claimed: StoredSchedule,
        claimed_until: Timestamp,
        result: Result<(), DeliveryError>,
        took: Duration,
    ) -> Result<(), RepositoryError> {
        let now = self.clock.now();
        let was_accepted = result.is_ok();
        let error = result.as_ref().err().map(ToString::to_string);
        let event = match result {
            Ok(()) => Event::Accept,
            Err(DeliveryError::Permanent(error)) => Event::Reject { error },
            Err(DeliveryError::Temporary(error)) => {
                let delay = retry_delay(claimed.schedule.progress.attempts, self.random.fraction());
                Event::Fail {
                    error,
                    retry_at: now.plus(delay),
                }
            }
        };
        let Ok(next) = claimed.schedule.apply(event, now) else {
            return Ok(());
        };
        let outcome = if was_accepted {
            AttemptOutcome::Delivered
        } else if next.is_retry() {
            AttemptOutcome::Retried
        } else {
            AttemptOutcome::Failed
        };
        self.metrics.attempt(outcome);
        tracing::info!(
            tenant = %claimed.schedule.tenant,
            schedule = %claimed.schedule.name,
            event_id = %claimed.schedule.run_id(),
            host = claimed.schedule.request.target.host(),
            attempt = claimed.schedule.progress.attempts,
            outcome = outcome.as_str(),
            duration_ms = took.as_millis() as u64,
            error,
            "attempted delivery"
        );

        // A retry goes to a random shard, which another server probably polls.
        // Otherwise a server that cannot reach any target, for example because
        // of its network, would make all the attempts of its events and fail.
        let retry_shard = next.is_retry().then(|| pick_shard(self.random.fraction()));
        let mut attempt = 1;
        loop {
            let updated = match retry_shard {
                Some(shard) => {
                    self.schedules
                        .update_and_move(&claimed, next.clone(), shard)
                        .await
                }
                None => self.schedules.update(&claimed, next.clone()).await,
            };
            match updated {
                Ok(_) => return Ok(()),
                // Either an earlier try of this loop did succeed, or the claim
                // ran out and another server has the schedule now.
                Err(RepositoryError::Store(KvError::Conflict)) => return Ok(()),
                Err(error) if attempt >= RECORD_ATTEMPTS || self.clock.now() >= claimed_until => {
                    return Err(error);
                }
                Err(_) => {
                    tokio::time::sleep(retry_delay(attempt, self.random.fraction())).await;
                    attempt += 1;
                }
            }
        }
    }
}

fn has_claim(schedule: &Schedule, id: &ClaimId) -> bool {
    matches!(&schedule.progress.state, State::Delivering { claim_id, .. } if claim_id == id)
}

struct OnDrop<F: Fn()>(F);

impl<F: Fn()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}
