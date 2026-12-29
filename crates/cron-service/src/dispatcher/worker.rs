use std::sync::Arc;
use std::time::Duration;

use kv::KvError;

use super::backlog::Started;
use crate::clock::Clock;
use crate::delivery::{Deliver, DeliveryError};
use crate::domain::{Event, Schedule, State, Timestamp, postpone_delay, retry_delay};
use crate::metrics::Metrics;
use crate::random::Random;
use crate::repository::{DueSchedule, RepositoryError, ScheduleRepository, StoredSchedule};

/// How often the outcome of a delivery is written before giving up. Losing it
/// means that the event is delivered again.
const RECORD_ATTEMPTS: u32 = 3;

/// Does the work on one schedule at a time. Who gets a turn, and how many run
/// at once, is up to the dispatcher.
pub struct Worker {
    pub schedules: Arc<ScheduleRepository>,
    pub target: Arc<dyn Deliver>,
    pub clock: Arc<dyn Clock>,
    pub random: Arc<Random>,
    pub metrics: Metrics,
    pub delivery_timeout: Duration,
    pub claim_length: Duration,
}

impl Worker {
    /// Takes one due schedule through one delivery attempt. This takes all of
    /// `started`, whose limits stay in use until it is dropped at the end.
    pub async fn handle(&self, started: Started) {
        self.metrics.in_flight.inc();
        // Also runs if the task is aborted or panics.
        let _in_flight = OnDrop(|| self.metrics.in_flight.dec());
        log_failure(self.try_handle(&started.due).await);
    }

    /// Makes a schedule due later, because its tenant has no capacity left.
    pub async fn postpone(&self, started: Started) {
        log_failure(self.try_postpone(&started.due).await);
    }

    async fn try_handle(&self, due: &DueSchedule) -> Result<(), RepositoryError> {
        let Some(found) = self.schedules.load_due(due, self.clock.now()).await? else {
            return Ok(());
        };
        let Some((claimed, claimed_until)) = self.claim(due, &found).await? else {
            return Ok(());
        };

        // The claim may have taken long to write. An attempt that could
        // outlast it might overlap with another worker's attempt.
        let now = self.clock.now();
        if now.plus(self.delivery_timeout) > claimed_until {
            self.metrics.attempt("skipped");
            // The target was not called, so the attempt should not count. This
            // puts back the schedule as it was before the claim.
            self.schedules.update(&claimed, found.schedule).await?;
            return Ok(());
        }
        if claimed.schedule.attempts == 1 {
            self.observe_start(&claimed.schedule, now);
        }
        let result = tokio::time::timeout(
            self.delivery_timeout,
            self.target.deliver(&claimed.schedule),
        )
        .await
        .unwrap_or_else(|_| {
            let message = "the target did not answer in time".to_owned();
            Err(DeliveryError::Temporary(message))
        });
        self.record(claimed, claimed_until, result).await
    }

    /// Claims the schedule for one attempt. Returns `None` if there is nothing
    /// to attempt, because the index was out of date or the event is too old.
    async fn claim(
        &self,
        due: &DueSchedule,
        found: &StoredSchedule,
    ) -> Result<Option<(StoredSchedule, Timestamp)>, RepositoryError> {
        let now = self.clock.now();
        let until = now.plus(self.claim_length);
        let claim_id = self.random.id();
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
                let current = self.schedules.load_due(due, self.clock.now()).await?;
                current
                    .filter(|current| has_claim(&current.schedule, &claim_id))
                    .ok_or(KvError::Unavailable(reason))?
            }
            result => result?,
        };
        let schedule = &claimed.schedule;
        if let State::Failed { .. } = schedule.state {
            self.metrics.attempt("expired");
            if schedule.attempts == 0 {
                self.observe_start(schedule, now);
            }
            tracing::warn!(
                tenant = %schedule.tenant,
                schedule = %schedule.name,
                error = schedule.last_error,
                "gave up on an event"
            );
            return Ok(None);
        }
        Ok(Some((claimed, until)))
    }

    fn observe_start(&self, schedule: &Schedule, now: Timestamp) {
        self.metrics.start_delay(now.since(schedule.fire_at));
    }

    async fn try_postpone(&self, due: &DueSchedule) -> Result<(), RepositoryError> {
        let Some(found) = self.schedules.load_due(due, self.clock.now()).await? else {
            return Ok(());
        };
        let now = self.clock.now();
        let lateness = now.since(found.schedule.fire_at);
        let until = now.plus(postpone_delay(lateness, self.random.fraction()));
        if let Ok(next) = found.schedule.apply(Event::Postpone { until }, now) {
            self.schedules.update(&found, next).await?;
            self.metrics.postponed.inc();
        }
        Ok(())
    }

    /// Stores how an attempt went.
    async fn record(
        &self,
        claimed: StoredSchedule,
        claimed_until: Timestamp,
        result: Result<(), DeliveryError>,
    ) -> Result<(), RepositoryError> {
        let now = self.clock.now();
        let event = match result {
            Ok(()) => Event::Accept,
            Err(DeliveryError::Permanent(error)) => Event::Reject { error },
            Err(DeliveryError::Temporary(error)) => {
                let delay = retry_delay(claimed.schedule.attempts, self.random.fraction());
                Event::Fail {
                    error,
                    retry_at: now.plus(delay),
                }
            }
        };
        let Ok(next) = claimed.schedule.apply(event, now) else {
            return Ok(());
        };
        let outcome = match next.state {
            State::Delivered { .. } => "delivered",
            State::Scheduled { .. } => "retried",
            _ => "failed",
        };
        self.metrics.attempt(outcome);
        tracing::info!(
            tenant = %next.tenant,
            schedule = %next.name,
            event_id = %next.event_id,
            attempt = next.attempts,
            outcome,
            error = next.last_error,
            "attempted delivery"
        );

        let mut attempt = 1;
        loop {
            match self.schedules.update(&claimed, next.clone()).await {
                Ok(_) => return Ok(()),
                // Either an earlier try of this loop did succeed, or the claim
                // ran out and another worker has the schedule now.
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

fn has_claim(schedule: &Schedule, id: &str) -> bool {
    matches!(&schedule.state, State::Delivering { claim_id, .. } if claim_id == id)
}

fn log_failure(result: Result<(), RepositoryError>) {
    match result {
        Ok(()) => {}
        // Another worker got there first.
        Err(RepositoryError::Store(KvError::Conflict)) => {}
        // The schedule is still in the due index, or will be once the claim
        // runs out, so a later poll finds it again.
        Err(error) => tracing::warn!(%error, "could not handle a due schedule"),
    }
}

struct OnDrop<F: Fn()>(F);

impl<F: Fn()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}
