//! Takes one schedule that is due through one attempt to deliver its event.
//!
//! There are four steps: read the schedule, claim it so that no other server
//! makes an attempt at the same time, send the event to its target, and store
//! the outcome. At each step the store may fail, or somebody may have changed
//! the schedule in between. This file decides what happens then.
//!
//! The due index also lists when to look for failures that a tenant has not been told
//! of. That takes a slot like an attempt, and `failure_messages` does the work.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Notify, OwnedSemaphorePermit, watch};
use tokio::time::Instant;

use super::backlog::{FailedEvent, Started};
use super::daily_runs::DailyRuns;
use super::shards::HeldShards;
use crate::clock::Clock;
use crate::delivery::{Deliver, DeliveryError, HeldSlots};
use crate::domain::{
    CheckOutcome, Claim, ClaimId, EndedRun, Progress, Schedule, State, Step, Timestamp, Transition,
    retry_delay,
};
use crate::failure_messages::FailureMessages;
use crate::metrics::{AttemptOutcome, LeftOut, Metrics};
use crate::random::Random;
use crate::storage::{DueItem, ScheduleStorage, StorageError, StoredSchedule, pick_other_shard};

/// How often the outcome of a delivery is written before giving up. Losing it
/// means that the event is delivered again.
const RECORD_ATTEMPTS: u32 = 3;

/// How long to leave a schedule alone that cannot be read. It takes a person
/// or another release to change that.
const UNREADABLE_PAUSE: Duration = Duration::from_secs(10 * 60);

/// The part of a server that makes the attempts. Each call makes one, for one
/// schedule, or looks for the failures of one tenant. Who gets a turn, and how many run
/// at once, is up to the dispatcher.
pub struct Attempts {
    pub schedules: Arc<ScheduleStorage>,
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
    pub daily_runs: DailyRuns,
    pub messages: FailureMessages,
    /// The shards of this server, which its retries avoid.
    pub held: watch::Receiver<HeldShards>,
}

/// What became of an entry of the due index.
enum Outcome {
    /// It is out of date now. If the schedule needs more work, the index lists
    /// it with another due time.
    Settled,
    /// Nothing has changed, so it has to be handled again.
    Unchanged,
    /// Another attempt is in progress, and can go on until then. The schedule keeps its
    /// due time meanwhile, so the index still lists it.
    Claimed(Timestamp),
}

/// An attempt whose end has to be stored.
struct EndedAttempt {
    claim_id: ClaimId,
    claimed_until: Timestamp,
    outcome: Transition,
    at: Timestamp,
}

impl EndedAttempt {
    /// What its outcome leads to for `schedule`, or `None` if that no longer matters.
    fn change(&self, schedule: &Schedule) -> Option<Step> {
        schedule.end_attempt(&self.claim_id, self.outcome.clone(), self.at)
    }
}

impl Attempts {
    /// Takes one due schedule through one delivery attempt. The slots stay in
    /// use until the end, and longer if the target needs them longer, see
    /// [`HeldSlots`].
    ///
    /// After a failure of the store, that is a little later. Each slot then
    /// makes only a few calls per pause, so the load on a store in trouble does
    /// not depend on how much is due.
    pub async fn make(&self, started: Started, server_slot: OwnedSemaphorePermit) {
        let slots = self.hold(server_slot, &started);
        let result = if started.due.is_for_messages() {
            let tenant = &started.due.target.tenant;
            let checked = self.messages.check(tenant, &slots).await;
            // One that was not accepted has its own rule for when to try again.
            if checked == Ok(CheckOutcome::Accepted) {
                started.target_answered();
            }
            checked.map(|_| Outcome::Settled)
        } else {
            self.try_make(&started, &slots).await
        };
        match result {
            Ok(Outcome::Settled) => started.settled(),
            Ok(Outcome::Claimed(until)) => started.claimed_for(until.since(self.clock.now())),
            // After a conflict, another server or a caller has changed it. An
            // update by the caller can leave it due at the same time.
            Ok(Outcome::Unchanged) | Err(StorageError::Conflict) => {}
            Err(error @ StorageError::Unreadable { .. }) => {
                tracing::error!(%error, "skipped an item that is due");
                started.leave_alone_for(UNREADABLE_PAUSE);
            }
            // The schedule is still in the due index, so a later poll finds it again.
            Err(error @ (StorageError::Unavailable(_) | StorageError::Invalid(_))) => {
                tracing::warn!(%error, "could not handle an item that is due");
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

    /// The steps of [`Self::make`]: reads the schedule, claims it, calls the
    /// target and stores how that went.
    async fn try_make(
        &self,
        started: &Started,
        slots: &HeldSlots,
    ) -> Result<Outcome, StorageError> {
        let due = &started.due;
        let Some(found) = self.schedules.load_due(due).await? else {
            return Ok(Outcome::Settled);
        };
        if let State::Delivering { claimed_until, .. } = found.schedule.progress.state
            && self.clock.now() < claimed_until
        {
            return Ok(Outcome::Claimed(claimed_until));
        }
        let Some((claimed, given_up)) = self.claim(started, &found).await? else {
            return Ok(Outcome::Settled);
        };
        let now = self.clock.now();
        let State::Delivering {
            claimed_until,
            claim_id,
        } = claimed.schedule.progress.state.clone()
        else {
            self.report_given_up(started, &found.schedule, given_up, now);
            return Ok(Outcome::Settled);
        };

        // The claim may have taken long to write. An attempt that could
        // outlast it might overlap with another server's attempt.
        if now.plus(self.delivery_timeout) > claimed_until {
            self.metrics.attempt(AttemptOutcome::Skipped);
            // The target was not called, so the attempt should not count. This
            // puts back the schedule as it was before the claim.
            self.schedules
                .update(&claimed, found.schedule.progress)
                .await?;
            return Ok(Outcome::Unchanged);
        }
        // The claim is for a later run if the one that was found is too old.
        self.report_given_up(started, &found.schedule, given_up, now);
        if claimed.schedule.progress.attempts == 1 {
            self.daily_runs.count(&claimed.schedule.tenant, now);
            // The claim may be for a later run than the one that was found.
            let expected = claimed.schedule.expected_start();
            self.observe_start(started, found.schedule.expected_start().max(expected), now);
        }
        let sent_at = Instant::now();
        let result = tokio::time::timeout(
            self.delivery_timeout,
            self.target.deliver(&claimed.schedule, slots.clone()),
        )
        .await
        .unwrap_or_else(|_| Err(DeliveryError::no_answer()));
        let took = sent_at.elapsed();
        let has_failed = matches!(result, Err(DeliveryError::Temporary(_)));
        if has_failed {
            started.target_failed(claimed.schedule.event_id());
        } else {
            started.target_answered();
        }
        self.metrics.delivery(took);
        let now = self.clock.now();
        let attempts = claimed.schedule.progress.attempts;
        let ended = EndedAttempt {
            claim_id,
            claimed_until,
            outcome: self.transition_of(result, attempts, now),
            at: now,
        };
        self.record(due, claimed, ended, took).await?;
        if has_failed && self.was_delivered_elsewhere(started.failed_before()).await {
            started.works_elsewhere();
        }
        Ok(Outcome::Settled)
    }

    /// Claims the schedule for one attempt. Returns `None` if the index was out
    /// of date. If the event is too old, its run comes back as well. The schedule is not
    /// claimed then, or the claim is for a later run that has also fired.
    async fn claim(
        &self,
        started: &Started,
        found: &StoredSchedule,
    ) -> Result<Option<(StoredSchedule, Option<EndedRun>)>, StorageError> {
        let due = &started.due;
        // The schedule was due when it was started. If the clock has been set
        // back a little since then, it still is.
        let now = self.clock.now().max(due.due_at);
        let until = now.plus(self.claim_length);
        let claim_id: ClaimId = self.random.id();
        let transition = Transition::Claim(Claim {
            until,
            claim_id,
            was_paused: started.is_try(),
        });
        let Ok(Step {
            progress: next,
            ended,
        }) = found.schedule.apply(transition, now)
        else {
            return Ok(None);
        };
        // The run that was found may be too old, and then it has failed.
        self.plan_message(&found.schedule, &next).await?;
        let claimed = match self.schedules.update(found, next.clone()).await {
            Err(StorageError::Unavailable(reason)) => {
                // The claim may have been stored. Its ID tells it from those of
                // other servers. Walking away from it would
                // use up an attempt without calling the target.
                let current = self.schedules.load_due(due).await?;
                current
                    .filter(|current| current.schedule.progress == next)
                    .ok_or(StorageError::Unavailable(reason))?
            }
            result => result?,
        };
        Ok(Some((claimed, ended)))
    }

    /// Whether another server has delivered one of the events that have `failed` here. If
    /// so, it is this server that cannot reach their target.
    async fn was_delivered_elsewhere(&self, failed: &[FailedEvent]) -> bool {
        for FailedEvent { due, event } in failed {
            let found = self.schedules.load_due(due).await;
            if let Ok(Some(found)) = found
                && found.schedule.has_accepted(event)
            {
                return true;
            }
        }
        false
    }

    /// Has the tenant told if `schedule` has failed once it goes on to `next`. This comes
    /// before that is stored, see [`FailureMessages::expect_failure`].
    async fn plan_message(&self, schedule: &Schedule, next: &Progress) -> Result<(), StorageError> {
        let failed_at = next.failed_at();
        if failed_at.is_some() && failed_at != schedule.progress.failed_at() {
            self.messages.expect_failure(&schedule.tenant).await?;
        }
        Ok(())
    }

    /// Reports that the present run of `schedule` was given up, if it was.
    fn report_given_up(
        &self,
        started: &Started,
        schedule: &Schedule,
        given_up: Option<EndedRun>,
        now: Timestamp,
    ) {
        let Some(run) = given_up else {
            return;
        };
        self.metrics.attempt(AttemptOutcome::Expired);
        let expected = schedule.expected_start();
        if schedule.progress.attempts == 0 {
            self.observe_start(started, expected, now);
        }
        tracing::warn!(
            tenant = %schedule.tenant,
            schedule = %schedule.name,
            event_id = %schedule.event_id(),
            error = run.error,
            "gave up on an event"
        );
        let reason = match started.held_until() {
            Some(held) if held > expected => LeftOut::Paused,
            _ => LeftOut::Behind,
        };
        self.report_left_out(reason, schedule, run.left_out);
    }

    fn report_left_out(&self, reason: LeftOut, schedule: &Schedule, count: usize) {
        if count > 0 {
            self.metrics.runs_left_out(reason, count);
            tracing::warn!(
                tenant = %schedule.tenant,
                schedule = %schedule.name,
                count,
                reason = reason.as_str(),
                "left out runs that came due while an earlier one waited"
            );
        }
    }

    /// Records how late an event is attempted or given up. Only what the service could
    /// have done earlier counts, so the time begins when a pause let the event start.
    fn observe_start(&self, started: &Started, expected: Timestamp, now: Timestamp) {
        let possible = started
            .held_until()
            .map_or(expected, |held| held.max(expected));
        self.metrics.lateness(now.since(possible));
    }

    /// Stores how an attempt went, which `took` this long.
    async fn record(
        &self,
        due: &DueItem,
        claimed: StoredSchedule,
        ended: EndedAttempt,
        took: Duration,
    ) -> Result<(), StorageError> {
        let Some(next) = ended.change(&claimed.schedule) else {
            return Ok(());
        };
        self.report_attempt(&claimed.schedule, &next, took);
        if let Some(run) = &next.ended {
            self.report_left_out(LeftOut::Behind, &claimed.schedule, run.left_out);
        }
        self.store_end(due, claimed, next.progress, ended).await
    }

    /// What the result of an attempt means for its schedule.
    fn transition_of(
        &self,
        result: Result<(), DeliveryError>,
        attempts: u32,
        now: Timestamp,
    ) -> Transition {
        match result {
            Ok(()) => Transition::Accept,
            Err(DeliveryError::Permanent(error)) => Transition::Reject { error },
            Err(DeliveryError::Temporary(error)) => Transition::Fail {
                error,
                retry_at: now.plus(retry_delay(attempts, self.random.fraction())),
            },
        }
    }

    /// Reports an attempt of `schedule` that led to `next`.
    fn report_attempt(&self, schedule: &Schedule, next: &Step, took: Duration) {
        let (outcome, error) = match &next.ended {
            None => (AttemptOutcome::Retried, next.progress.last_error.as_ref()),
            Some(EndedRun { error: None, .. }) => (AttemptOutcome::Delivered, None),
            Some(EndedRun { error, .. }) => (AttemptOutcome::Failed, error.as_ref()),
        };
        self.metrics.attempt(outcome);
        tracing::info!(
            tenant = %schedule.tenant,
            schedule = %schedule.name,
            event_id = %schedule.event_id(),
            host = schedule.request.target.host(),
            attempt = schedule.progress.attempts,
            outcome = outcome.as_str(),
            duration_ms = took.as_millis() as u64,
            error,
            "attempted delivery"
        );
    }

    /// A shard for a retry, which another server polls if there is one. Otherwise a
    /// server that cannot reach a target, for example because of its network, could make
    /// all the attempts of an event. This is the same after every failure, so nobody has
    /// to find out on which side the trouble is.
    fn retry_shard(&self) -> u32 {
        let held = self.held.borrow().at(self.clock.now());
        pick_other_shard(&held, self.random.fraction())
    }

    /// Stores that `claimed` goes on to `next`. Tries again if that fails, for
    /// as long as the claim lasts.
    async fn store_end(
        &self,
        due: &DueItem,
        claimed: StoredSchedule,
        next: Progress,
        ended: EndedAttempt,
    ) -> Result<(), StorageError> {
        let (mut current, mut next) = (claimed, next);
        let mut attempt = 1;
        loop {
            let planned = self.plan_message(&current.schedule, &next).await;
            let updated = match planned {
                Err(error) => Err(error),
                Ok(()) if next.is_retry() => {
                    self.schedules
                        .update_and_move(&current, next.clone(), self.retry_shard())
                        .await
                }
                Ok(()) => self.schedules.update(&current, next.clone()).await,
            };
            let Err(mut error) = updated else {
                return Ok(());
            };
            if error == StorageError::Conflict {
                match self.schedules.load_due(due).await {
                    Ok(None) => return Ok(()),
                    Ok(Some(found)) => {
                        // If the caller has changed what later attempts are to do,
                        // the outcome of this one still counts. Otherwise an earlier
                        // try of this loop did succeed, or somebody else has ended
                        // the run.
                        let Some(after) = ended.change(&found.schedule) else {
                            return Ok(());
                        };
                        (current, next) = (found, after.progress);
                    }
                    Err(reading) => error = reading,
                }
            }
            if attempt >= RECORD_ATTEMPTS || self.clock.now() >= ended.claimed_until {
                return Err(error);
            }
            tokio::time::sleep(retry_delay(attempt, self.random.fraction())).await;
            attempt += 1;
        }
    }
}

struct OnDrop<F: Fn()>(F);

impl<F: Fn()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}
