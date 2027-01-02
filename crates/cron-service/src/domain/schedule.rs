//! What a schedule is, the states that it goes through, and what moves it from
//! one state to the next.
//!
//! If you read only one file of this service, read this one. A [`Transition`]
//! is something that happens to a schedule: a server claims it, an attempt
//! works or fails, or somebody cancels it. [`Schedule::apply`] says what each
//! transition does in each state, or why it is refused. It stores nothing, so
//! these rules can be read and tested without the servers and the store. An
//! update by the caller is not a transition, and has functions of its own here.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

use super::{
    ClaimId, ClientToken, EventId, Failure, FirstRun, MAX_AGE_SECONDS, MAX_RETRIES, MAX_URL_LENGTH,
    Name, Recurrence, RetryPolicy, ScheduleId, Timestamp, Timing, Window, WindowError, Zone,
    host_and_port,
};

pub const MAX_INPUT_BYTES: usize = 64 * 1024;

/// Counting has to end soon after an outage of any length. This is a week of
/// runs, one per minute.
const MOST_LEFT_OUT: usize = 7 * 24 * 60;

/// Shown to the caller when a server went away during an attempt.
const UNKNOWN_OUTCOME: &str = "the last attempt ended without a known outcome";

/// What a caller asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "StoredRequest", into = "StoredRequest")]
pub struct Request {
    pub timing: Timing,
    /// In which the caller gave the times.
    pub zone: Zone,
    pub target: Target,
    pub retry: RetryPolicy,
}

/// Which limit a request does not keep to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RequestError {
    #[error("the input is longer than {MAX_INPUT_BYTES} bytes")]
    InputTooLong,
    #[error("the target URL is longer than {MAX_URL_LENGTH} characters")]
    UrlTooLong,
    #[error("the target URL must not contain spaces, control characters or backslashes")]
    UrlNeedsRepair,
    #[error("the target URL is not a valid URL")]
    UrlInvalid,
    #[error("an event can have at most {MAX_RETRIES} retries")]
    TooManyRetries,
    #[error(
        "the age at which an event is given up must be {} to {} seconds",
        MAX_AGE_SECONDS.start(),
        MAX_AGE_SECONDS.end()
    )]
    AgeOutOfRange,
}

impl Request {
    /// Checks what a caller asks for. The times are checked separately, because
    /// that depends on the present time. A stored request is not checked again,
    /// so that a lower limit could not make a schedule unreadable.
    pub fn check_limits(&self) -> Result<(), RequestError> {
        if self.retry.max_retries > MAX_RETRIES {
            Err(RequestError::TooManyRetries)
        } else if !MAX_AGE_SECONDS.contains(&self.retry.max_age_seconds) {
            Err(RequestError::AgeOutOfRange)
        } else if self.target.input.len() > MAX_INPUT_BYTES {
            Err(RequestError::InputTooLong)
        } else if self.target.url.as_str().len() > MAX_URL_LENGTH {
            Err(RequestError::UrlTooLong)
        } else {
            Ok(())
        }
    }
}

/// Has one of the first two fields. A request with a window looks as it did
/// before there were recurring schedules, so older releases can read it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    window: Option<Window>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    recurrence: Option<Recurrence>,
    #[serde(default, skip_serializing_if = "Zone::is_utc")]
    zone: Zone,
    target: Target,
    retry: RetryPolicy,
}

impl From<Request> for StoredRequest {
    fn from(request: Request) -> Self {
        let (window, recurrence) = match request.timing {
            Timing::Once(window) => (Some(window), None),
            Timing::Recurring(recurrence) => (None, Some(recurrence)),
        };
        Self {
            window,
            recurrence,
            zone: request.zone,
            target: request.target,
            retry: request.retry,
        }
    }
}

impl TryFrom<StoredRequest> for Request {
    type Error = &'static str;

    fn try_from(stored: StoredRequest) -> Result<Self, Self::Error> {
        let timing = match (stored.window, stored.recurrence) {
            (Some(window), None) => Timing::Once(window),
            (None, Some(recurrence)) => Timing::Recurring(recurrence),
            _ => return Err("a request needs either a window or a recurrence"),
        };
        Ok(Self {
            timing,
            zone: stored.zone,
            target: stored.target,
            retry: stored.retry,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub url: Url,
    /// Sent as the request body, unchanged.
    pub input: String,
}

impl Target {
    /// The host that is called, with the port if it is not the usual one.
    pub fn host(&self) -> &str {
        host_and_port(&self.url)
    }
}

/// One event to deliver, or one that is delivered again and again. Each
/// delivery, with all its attempts, is a run. Runs of one schedule never
/// overlap.
///
/// Deliveries change only its `progress`. An update by the caller can change the
/// rest, except for what identifies it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    pub tenant: Name,
    pub name: Name,
    pub request: Request,
    /// Identifies the create call, so that a repeat of it is recognized. `None`
    /// after an update, since the schedule is not what that call asked for.
    pub client_token: Option<ClientToken>,
    pub id: ScheduleId,
    pub created_at: Timestamp,
    /// When the caller gave the present timing. A rate without a start counts
    /// from here.
    pub timing_since: Timestamp,
    /// The moment picked within the window. See [`Schedule::fire_at`] for that
    /// of the present run.
    pub first_fire_at: Timestamp,
    /// How long after its time each run of a recurring schedule fires. Zero for
    /// any other.
    pub run_delay: Duration,
    pub progress: Progress,
}

/// How far the present run has got.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    /// How many attempts have started.
    pub attempts: u32,
    pub last_error: Option<String>,
    pub state: State,
    /// Only recurring schedules have this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run: Option<Run>,
    /// Only a schedule that waits for the first run after an update can have
    /// this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced: Option<ReplacedRun>,
    /// Only for a recurring schedule. For any other, see [`Schedule::latest_failure`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Failure>,
}

/// Which run of a recurring schedule the rest of its progress is about.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Run {
    /// The time that the rule gives for this run.
    pub time: Timestamp,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last: Option<PastRun>,
}

/// How the run before the present one ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PastRun {
    pub time: Timestamp,
    pub attempts: u32,
    pub finished_at: Timestamp,
    /// `None` if the target accepted the event.
    pub error: Option<String>,
}

/// A run that an update of the times ended while an attempt was in progress.
/// The first run of the new times waits for that attempt, and its outcome is
/// still wanted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplacedRun {
    pub time: Timestamp,
    pub attempts: u32,
    /// The attempt has ended by then.
    pub claimed_until: Timestamp,
    pub claim_id: ClaimId,
}

/// `Scheduled` and `Delivering` are the states with work left to do, and both
/// carry the time at which a server has to look at the schedule next. A
/// delivery whose server crashed therefore comes due again like any other.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum State {
    /// Waiting for its first attempt or for a retry.
    Scheduled {
        due_at: Timestamp,
    },
    /// A server has claimed the schedule and may be calling the target. After
    /// `claimed_until`, any server may claim it again.
    Delivering {
        claimed_until: Timestamp,
        /// New for every claim. A server that got no answer to its claim can
        /// tell from this whether the claim was stored.
        claim_id: ClaimId,
    },
    Delivered {
        at: Timestamp,
    },
    Failed {
        at: Timestamp,
    },
    Canceled {
        at: Timestamp,
    },
}

/// What a server asks for when it wants to make an attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    /// The attempt has to be over by then.
    pub until: Timestamp,
    pub claim_id: ClaimId,
    /// Whether the event had to wait because others have failed at its endpoint. If it got
    /// too old, this is why. If its run is over, the next one is not attempted right away
    /// then, because it is not its turn to try the endpoint.
    pub was_paused: bool,
}

/// Everything that can happen to a schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Transition {
    /// A server found the schedule due and wants to attempt delivery.
    Claim(Claim),
    /// The target accepted the event.
    Accept,
    /// The attempt failed and may be repeated at `retry_at`.
    Fail { error: String, retry_at: Timestamp },
    /// The attempt failed in a way that a retry cannot fix.
    Reject { error: String },
    /// The caller no longer wants the event.
    Cancel,
    /// An operator ends the schedule, whatever it is doing. An attempt in
    /// progress may still arrive.
    Stop,
}

/// What a transition leads to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Step {
    pub progress: Progress,
    /// The run that is over now. `None` if the run goes on, or if somebody canceled the
    /// schedule.
    pub ended: Option<EndedRun>,
}

impl Step {
    fn without_end(progress: Progress) -> Self {
        Self {
            progress,
            ended: None,
        }
    }
}

/// How a run ended. A schedule that runs once has a single run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndedRun {
    /// `None` if the target accepted the event.
    pub error: Option<String>,
    /// How many runs after it will never be attempted. They came due while the service
    /// was behind, and are not the latest one. At most [`MOST_LEFT_OUT`].
    pub left_out: usize,
}

/// Why a transition does not apply to a schedule in its current state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum Refusal {
    #[error("the schedule is not due")]
    NotDue,
    #[error("a delivery is in progress")]
    DeliveryInProgress,
    #[error("no delivery is in progress")]
    NotDelivering,
    #[error("the schedule has already finished")]
    Finished,
}

impl Schedule {
    /// A schedule that is created at `now` and begins with `first`.
    pub fn new(
        tenant: Name,
        name: Name,
        request: Request,
        client_token: Option<ClientToken>,
        id: ScheduleId,
        first: &FirstRun,
        now: Timestamp,
    ) -> Self {
        Self {
            tenant,
            name,
            request,
            client_token,
            id,
            created_at: now,
            timing_since: now,
            first_fire_at: first.fire_at,
            run_delay: first.delay,
            // Not due earlier than now, so that a late call does not look like an
            // event that has been waiting.
            progress: Progress::before(first, None, now),
        }
    }

    /// Returns what `transition` leads to. It has an answer in every state.
    pub fn apply(&self, transition: Transition, now: Timestamp) -> Result<Step, Refusal> {
        let progress = &self.progress;
        match (&progress.state, transition) {
            (State::Scheduled { due_at: next }, Transition::Claim(claim))
            | (
                State::Delivering {
                    claimed_until: next,
                    ..
                },
                Transition::Claim(claim),
            ) => {
                if now < *next {
                    return Err(Refusal::NotDue);
                }
                Ok(self.start_attempt(claim, now))
            }

            (State::Delivering { .. }, Transition::Accept) => Ok(self.end_run(None, now)),
            (State::Delivering { .. }, Transition::Fail { error, retry_at }) => {
                let can_retry = progress.attempts < self.request.retry.max_attempts()
                    && retry_at <= self.deadline();
                if can_retry {
                    let retry = State::Scheduled { due_at: retry_at };
                    Ok(Step::without_end(progress.with_error(error, retry)))
                } else {
                    Ok(self.end_run(Some(error), now))
                }
            }
            (State::Delivering { .. }, Transition::Reject { error }) => {
                Ok(self.end_run(Some(error), now))
            }
            (
                State::Scheduled { .. },
                Transition::Accept | Transition::Fail { .. } | Transition::Reject { .. },
            ) => Err(Refusal::NotDelivering),

            (State::Scheduled { .. }, Transition::Cancel | Transition::Stop)
            | (State::Delivering { .. }, Transition::Stop) => Ok(self.cancel(now)),
            // Ends all later runs. The present one may still arrive. Waiting for
            // it could take many tries if the schedule runs often.
            (State::Delivering { .. }, Transition::Cancel) if progress.run.is_some() => {
                Ok(self.cancel(now))
            }
            // The target may have the event already, so it would be wrong to
            // tell the caller that it was canceled.
            (State::Delivering { .. }, Transition::Cancel) => Err(Refusal::DeliveryInProgress),
            // The caller repeated a cancellation that had worked.
            (State::Canceled { .. }, Transition::Cancel | Transition::Stop) => {
                Ok(Step::without_end(progress.clone()))
            }

            (State::Delivered { .. } | State::Failed { .. } | State::Canceled { .. }, _) => {
                Err(Refusal::Finished)
            }
        }
    }

    /// Returns what it leads to when the attempt with the claim `claim_id` ends with
    /// `outcome`. `None` if that no longer matters, because the claim has run out and
    /// somebody else has gone on, or the schedule was canceled.
    ///
    /// An update can have changed the times during the attempt. Its run is over
    /// then, however the attempt went.
    pub fn end_attempt(
        &self,
        claim_id: &ClaimId,
        outcome: Transition,
        now: Timestamp,
    ) -> Option<Step> {
        let progress = &self.progress;
        match (&progress.state, &progress.replaced) {
            (State::Delivering { claim_id: own, .. }, _) if own == claim_id => {
                self.apply(outcome, now).ok()
            }
            (_, Some(replaced)) if replaced.claim_id == *claim_id => {
                let error = match outcome {
                    Transition::Fail { error, .. } | Transition::Reject { error } => Some(error),
                    Transition::Claim(_)
                    | Transition::Accept
                    | Transition::Cancel
                    | Transition::Stop => None,
                };
                let progress = progress.with_end_of_replaced(replaced, error, now);
                Some(Step::without_end(progress))
            }
            _ => None,
        }
    }

    /// Whether an update can change this schedule now.
    pub fn check_update(&self) -> Result<(), Refusal> {
        match self.progress.state {
            State::Scheduled { .. } => Ok(()),
            // An update still counts for the runs that follow.
            State::Delivering { .. } if self.progress.run.is_some() => Ok(()),
            State::Delivering { .. } => Err(Refusal::DeliveryInProgress),
            State::Delivered { .. } | State::Failed { .. } | State::Canceled { .. } => {
                Err(Refusal::Finished)
            }
        }
    }

    /// Whether the present run can go on with `request`. The end of a recurring
    /// schedule may differ, because it changes nothing about the runs before it.
    pub fn has_timing_of(&self, request: &Request) -> bool {
        let is_same = match (&self.request.timing, &request.timing) {
            (Timing::Recurring(own), Timing::Recurring(other)) => own.differs_only_in_end(other),
            (own, other) => own == other,
        };
        is_same && self.request.zone == request.zone
    }

    /// This schedule with another request that has the same timing. The present
    /// run goes on where it is, and its next attempt follows the new request.
    /// Receivers know the run by the same ID, so one that has handled it does not
    /// do so again.
    ///
    /// Fails if the new end is before the present run, since no run is left then.
    pub fn with_request(&self, request: Request) -> Result<Self, WindowError> {
        if let (Some(run), Timing::Recurring(recurrence)) = (&self.progress.run, &request.timing)
            && recurrence.end.is_some_and(|end| end < run.time)
        {
            return Err(WindowError::NeverRuns);
        }
        Ok(Self {
            request,
            client_token: None,
            progress: Progress {
                failure: self.progress.failure_before_update(),
                ..self.progress.clone()
            },
            ..self.clone()
        })
    }

    /// This schedule with another request and timing. Its present run gets no
    /// further attempt.
    pub fn with_timing(&self, request: Request, first: &FirstRun, now: Timestamp) -> Self {
        // Runs must not overlap. The attempt in progress can be one from before
        // an earlier update.
        let replaced = self.progress.replaced_by_update();
        let not_before = match &replaced {
            Some(replaced) => replaced.claimed_until.max(now),
            None => now,
        };
        let last = self.progress.run.as_ref().and_then(|run| run.last.clone());
        Self {
            timing_since: now,
            first_fire_at: first.fire_at,
            run_delay: first.delay,
            progress: Progress {
                replaced,
                failure: self.progress.failure_before_update(),
                ..Progress::before(first, last, not_before)
            },
            request,
            client_token: None,
            ..self.clone()
        }
    }

    /// When the present run was meant to be delivered for the first time.
    pub fn fire_at(&self) -> Timestamp {
        match &self.progress.run {
            Some(run) => run.time.plus(self.run_delay),
            None => self.first_fire_at,
        }
    }

    /// The time that the caller asked for, before a moment in the window was
    /// picked.
    pub fn time(&self) -> Timestamp {
        match (&self.progress.run, &self.request.timing) {
            (Some(run), _) => run.time,
            (None, Timing::Once(window)) => window.start(),
            (None, Timing::Recurring(_)) => self.first_fire_at,
        }
    }

    /// Sent with every attempt of the present run, so that the receiver can
    /// recognize repeats. Every run has another one, also if an update starts
    /// the next one within the same second.
    pub fn event_id(&self) -> EventId {
        match &self.progress.run {
            Some(run) => self.event_id_of_run(run.time),
            None => self.id.to_string().into(),
        }
    }

    fn event_id_of_run(&self, time: Timestamp) -> EventId {
        format!("{}-{}", self.id, time.as_millis()).into()
    }

    /// Whether the target is known to have accepted this event. Of a recurring schedule,
    /// only the present run and the one before it are known.
    pub fn has_accepted(&self, event: &EventId) -> bool {
        let run = self.progress.run.as_ref();
        match run.and_then(|run| run.last.as_ref()) {
            Some(last) if self.event_id_of_run(last.time) == *event => last.error.is_none(),
            _ => {
                let is_delivered = matches!(self.progress.state, State::Delivered { .. });
                is_delivered && self.event_id() == *event
            }
        }
    }

    /// When the first attempt of the present run should start. This is later than
    /// its fire time if it was asked for later, or if an update made it wait for
    /// the attempt before it.
    pub fn expected_start(&self) -> Timestamp {
        let start = self.fire_at().max(self.timing_since);
        match self.progress.state {
            State::Scheduled { due_at } if self.progress.attempts == 0 => start.max(due_at),
            State::Scheduled { .. }
            | State::Delivering { .. }
            | State::Delivered { .. }
            | State::Failed { .. }
            | State::Canceled { .. } => start,
        }
    }

    /// The last moment at which an attempt may start. The age of an event counts
    /// from when it should have started, or it could be too old as soon as it is
    /// accepted.
    ///
    /// A run also gives way to the next one. Otherwise a target that is down
    /// for a while would get more and more runs to catch up with.
    pub fn deadline(&self) -> Timestamp {
        let oldest = self.expected_start().plus(self.request.retry.max_age());
        let next_run = self.progress.run.as_ref().and_then(|run| {
            let next = self.next_time(run.time)?;
            Some(next.plus(self.run_delay).minus(Duration::from_millis(1)))
        });
        next_run.map_or(oldest, |next_run| next_run.min(oldest))
    }

    fn next_time(&self, after: Timestamp) -> Option<Timestamp> {
        match &self.request.timing {
            Timing::Once(_) => None,
            Timing::Recurring(recurrence) => {
                recurrence.next_after(after, self.timing_since, &self.request.zone)
            }
        }
    }

    /// The time of the run that follows `run` at `now`. If several are due by
    /// now, for example after an outage, that is the latest one, and the others
    /// are left out.
    fn time_after(&self, run: &Run, now: Timestamp) -> Option<Timestamp> {
        let has_fired = |time: Timestamp| time.plus(self.run_delay) <= now;
        // One that fired before this would be too old, which also limits how
        // many there are to go through.
        let too_old = now.minus(self.request.retry.max_age().saturating_add(self.run_delay));
        let just_before = too_old.minus(Duration::from_millis(1));
        let mut time = self.next_time(run.time.max(just_before))?;
        while let Some(later) = self.next_time(time).filter(|later| has_fired(*later)) {
            time = later;
        }
        Some(time)
    }

    /// What last went wrong with this schedule, whether its tenant has heard of it or
    /// not.
    pub fn latest_failure(&self) -> Option<Failure> {
        let progress = &self.progress;
        match (&progress.run, &progress.state) {
            (None, State::Failed { at }) => Some(Failure {
                time: self.time(),
                attempts: progress.attempts,
                error: progress.last_error.clone(),
                missed_runs: 0,
                listed_at: *at,
                is_over: false,
            }),
            _ => progress.failure.clone(),
        }
    }

    /// How many runs will never be attempted once `run` has ended at `now` and the one at
    /// `next` follows, and the time of the latest of them. If no other run follows, these
    /// are all that have fired. Stops counting at [`MOST_LEFT_OUT`].
    fn left_out(
        &self,
        run: &Run,
        next: Option<Timestamp>,
        now: Timestamp,
    ) -> (usize, Option<Timestamp>) {
        let end = next.unwrap_or(now.minus(self.run_delay).plus(Duration::from_millis(1)));
        self.times_between(self.next_time(run.time), end)
            .fold((0, None), |(count, _), time| (count + 1, Some(time)))
    }

    /// The latest failure once `run`, the present one, has ended at `now` with `error`,
    /// and `left_out` runs after it were left out, the latest at `latest_left_out`.
    fn failure_after(
        &self,
        run: &Run,
        error: Option<&str>,
        left_out: usize,
        latest_left_out: Option<Timestamp>,
        now: Timestamp,
    ) -> Option<Failure> {
        let before = self.progress.failure.as_ref();
        let attempts = self.progress.attempts;
        let has_failed = attempts > 0 && error.is_some();
        let time = match latest_left_out {
            Some(latest) if !has_failed => latest,
            None if error.is_none() => return before.map(Failure::over),
            _ => run.time,
        };
        let failure = Failure {
            time,
            attempts: if has_failed { attempts } else { 0 },
            error: error.map(str::to_owned),
            missed_runs: left_out as u32 + u32::from(attempts == 0),
            listed_at: now,
            is_over: false,
        };
        Some(failure.following(before))
    }

    /// How many runs will never be attempted because an update made `updated` of
    /// this schedule at `now`: those whose time had come, and that had no attempt.
    /// Stops counting at [`MOST_LEFT_OUT`].
    pub fn left_out_by_update(&self, updated: &Self, now: Timestamp) -> usize {
        let Some(run) = &self.progress.run else {
            return 0;
        };
        let after_now = now.plus(Duration::from_millis(1));
        let end = match &updated.progress.run {
            Some(run) => run.time.min(after_now),
            None => after_now,
        };
        let first = if self.progress.attempts == 0 {
            Some(run.time)
        } else {
            self.next_time(run.time)
        };
        self.times_between(first, end).count()
    }

    /// The times from `first` until just before `end`, and at most
    /// [`MOST_LEFT_OUT`].
    fn times_between(
        &self,
        first: Option<Timestamp>,
        end: Timestamp,
    ) -> impl Iterator<Item = Timestamp> {
        std::iter::successors(first, |time| self.next_time(*time))
            .take_while(move |time| *time < end)
            .take(MOST_LEFT_OUT)
    }

    fn cancel(&self, now: Timestamp) -> Step {
        Step::without_end(self.progress.with_state(State::Canceled { at: now }))
    }

    /// Ends the present run, and with it the schedule if there is no other one.
    fn end_run(&self, error: Option<String>, now: Timestamp) -> Step {
        let progress = &self.progress;
        let state = match error {
            Some(_) => State::Failed { at: now },
            None => State::Delivered { at: now },
        };
        let mut after = Progress {
            last_error: error.clone(),
            failure: None,
            ..progress.with_state(state)
        };
        let mut left_out = 0;
        if let Some(run) = &progress.run {
            let next = self.time_after(run, now);
            if let Some(time) = next {
                let last = PastRun {
                    time: run.time,
                    attempts: progress.attempts,
                    finished_at: now,
                    error: error.clone(),
                };
                after = Progress {
                    run: Some(Run {
                        time,
                        last: Some(last),
                    }),
                    ..Progress::waiting_until(time.plus(self.run_delay))
                };
            }
            let (count, latest) = self.left_out(run, next, now);
            after.failure = self.failure_after(run, error.as_deref(), count, latest, now);
            left_out = count;
        }
        Step {
            progress: after,
            ended: Some(EndedRun { error, left_out }),
        }
    }

    /// What a claim leads to. Another attempt starts, unless there have been enough or
    /// the event is too old. In that case its run ends, and a recurring schedule goes on
    /// to its next one.
    fn start_attempt(&self, claim: Claim, now: Timestamp) -> Step {
        let progress = &self.progress.without_replaced();
        // Attempts are counted when they start. A delivery that crashes its
        // server every time therefore still runs out of attempts.
        let error = if progress.attempts >= self.request.retry.max_attempts() {
            match progress.state {
                State::Delivering { .. } => UNKNOWN_OUTCOME,
                State::Scheduled { .. }
                | State::Delivered { .. }
                | State::Failed { .. }
                | State::Canceled { .. } => "an update left no attempts",
            }
        } else if now > self.deadline() {
            match progress.state {
                State::Delivering { .. } => {
                    "the last attempt ended without a known outcome, and it is too late for another"
                }
                State::Scheduled { .. }
                | State::Delivered { .. }
                | State::Failed { .. }
                | State::Canceled { .. } => match claim.was_paused {
                    true => "the event expired while its target did not accept events",
                    false => "the event expired before it could be delivered",
                },
            }
        } else {
            return Step::without_end(Progress {
                attempts: progress.attempts + 1,
                ..progress.with_state(State::Delivering {
                    claimed_until: claim.until,
                    claim_id: claim.claim_id,
                })
            });
        };
        let given_up = self.end_run(Some(error.to_owned()), now);
        match given_up.progress.state {
            // The next run has fired as well. It is neither too old nor has it
            // been attempted, so this goes no deeper.
            State::Scheduled { due_at } if due_at <= now && !claim.was_paused => {
                let next = Self {
                    progress: given_up.progress,
                    ..self.clone()
                };
                Step {
                    ended: given_up.ended,
                    ..next.start_attempt(claim, now)
                }
            }
            State::Scheduled { .. }
            | State::Delivering { .. }
            | State::Delivered { .. }
            | State::Failed { .. }
            | State::Canceled { .. } => given_up,
        }
    }
}

impl Progress {
    /// Before the first run of a timing, which waits until `not_before`. `last`
    /// is the run before it, if an update has changed the timing.
    fn before(first: &FirstRun, last: Option<PastRun>, not_before: Timestamp) -> Self {
        Self {
            run: first.time.map(|time| Run { time, last }),
            ..Self::waiting_until(first.fire_at.max(not_before))
        }
    }

    /// Nothing has been attempted yet.
    pub fn waiting_until(due_at: Timestamp) -> Self {
        Self {
            attempts: 0,
            last_error: None,
            state: State::Scheduled { due_at },
            run: None,
            replaced: None,
            failure: None,
        }
    }

    /// The run whose attempt may be in progress, for an update that ends it.
    fn replaced_by_update(&self) -> Option<ReplacedRun> {
        match (&self.state, &self.run) {
            (
                State::Delivering {
                    claimed_until,
                    claim_id,
                },
                Some(run),
            ) => Some(ReplacedRun {
                time: run.time,
                attempts: self.attempts,
                claimed_until: *claimed_until,
                claim_id: claim_id.clone(),
            }),
            _ => self.replaced.clone(),
        }
    }

    /// The latest failure, for an update. The caller may have corrected what was
    /// wrong, and wants to hear of it if that did not help.
    fn failure_before_update(&self) -> Option<Failure> {
        self.failure.as_ref().map(Failure::over)
    }

    /// Makes `replaced` the last run. A schedule that now runs once has no last
    /// run, so only the logs say how that attempt went. It is no failure that the
    /// tenant has to hear of, since its own update ended the run.
    fn with_end_of_replaced(
        &self,
        replaced: &ReplacedRun,
        error: Option<String>,
        finished_at: Timestamp,
    ) -> Self {
        let last = PastRun {
            time: replaced.time,
            attempts: replaced.attempts,
            finished_at,
            error,
        };
        Self {
            run: self.run.as_ref().map(|run| Run {
                time: run.time,
                last: Some(last),
            }),
            replaced: None,
            ..self.clone()
        }
    }

    /// For the time after the claim of the replaced run. Nobody has stored its
    /// outcome, so its server has probably crashed.
    fn without_replaced(&self) -> Self {
        match &self.replaced {
            Some(replaced) => {
                let error = Some(UNKNOWN_OUTCOME.to_owned());
                self.with_end_of_replaced(replaced, error, replaced.claimed_until)
            }
            None => self.clone(),
        }
    }

    /// Whether a further attempt of the same run follows.
    pub fn is_retry(&self) -> bool {
        matches!(self.state, State::Scheduled { .. }) && self.attempts > 0
    }

    /// When a server has to look at the schedule next. `None` once it has
    /// finished.
    pub fn due_at(&self) -> Option<Timestamp> {
        match self.state {
            State::Scheduled { due_at } => Some(due_at),
            State::Delivering { claimed_until, .. } => Some(claimed_until),
            State::Delivered { .. } | State::Failed { .. } | State::Canceled { .. } => None,
        }
    }

    /// When the schedule ended, whether its event was delivered or not. It is
    /// kept for some time from then on. `None` while a server still has to look
    /// at it.
    pub fn finished_at(&self) -> Option<Timestamp> {
        match self.state {
            State::Delivered { at } | State::Failed { at } | State::Canceled { at } => Some(at),
            State::Scheduled { .. } | State::Delivering { .. } => None,
        }
    }

    /// From when the schedule is in the list of failures. One that the caller has
    /// canceled is not in it.
    pub fn failed_at(&self) -> Option<Timestamp> {
        match self.state {
            State::Failed { at } => Some(at),
            State::Canceled { .. } => None,
            State::Scheduled { .. } | State::Delivering { .. } | State::Delivered { .. } => {
                self.failure.as_ref().map(|failure| failure.listed_at)
            }
        }
    }

    fn with_state(&self, state: State) -> Self {
        Self {
            state,
            replaced: None,
            ..self.clone()
        }
    }

    fn with_error(&self, error: String, state: State) -> Self {
        Self {
            last_error: Some(error),
            ..self.with_state(state)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{seconds, test_schedule};

    const NOW: i64 = 1000;

    fn in_state(state: State) -> Schedule {
        Schedule {
            first_fire_at: seconds(NOW),
            progress: Progress {
                attempts: 1,
                last_error: None,
                state,
                run: None,
                replaced: None,
                failure: None,
            },
            ..test_schedule("s")
        }
    }

    fn scheduled(due_at: i64) -> Schedule {
        in_state(State::Scheduled {
            due_at: seconds(due_at),
        })
    }

    fn delivering(claimed_until: i64) -> Schedule {
        in_state(State::Delivering {
            claimed_until: seconds(claimed_until),
            claim_id: "old".to_owned().into(),
        })
    }

    fn claim() -> Transition {
        Transition::Claim(Claim {
            until: seconds(NOW + 30),
            claim_id: "new".to_owned().into(),
            was_paused: false,
        })
    }

    fn fail() -> Transition {
        Transition::Fail {
            error: "status 503".into(),
            retry_at: seconds(NOW + 2),
        }
    }

    fn reject() -> Transition {
        Transition::Reject {
            error: "status 400".into(),
        }
    }

    #[test]
    fn a_target_is_known_by_its_host_and_unusual_port() {
        for (url, host) in [
            ("https://Example.com/hook?a=b", "example.com"),
            ("https://example.com:443/", "example.com"),
            ("https://example.com:8443/", "example.com:8443"),
            ("https://[2606:4700::1111]/", "[2606:4700::1111]"),
        ] {
            let target = Target {
                url: url.parse().unwrap(),
                input: String::new(),
            };
            assert_eq!(target.host(), host);
        }
    }

    /// The whole table: each state against each transition, in the order claim,
    /// accept, fail, reject, cancel, stop.
    #[test]
    fn every_transition_has_an_answer_in_every_state() {
        let now = seconds(NOW);
        let at = seconds(NOW - 1);
        let retry = State::Scheduled {
            due_at: seconds(NOW + 2),
        };
        let claimed = State::Delivering {
            claimed_until: seconds(NOW + 30),
            claim_id: "new".to_owned().into(),
        };
        let delivered = State::Delivered { at: now };
        let failed = State::Failed { at: now };
        let canceled = State::Canceled { at: now };

        use Refusal::*;
        let table = [
            (
                scheduled(NOW + 1),
                [
                    Err(NotDue),
                    Err(NotDelivering),
                    Err(NotDelivering),
                    Err(NotDelivering),
                    Ok(canceled.clone()),
                    Ok(canceled.clone()),
                ],
            ),
            (
                scheduled(NOW),
                [
                    Ok(claimed.clone()),
                    Err(NotDelivering),
                    Err(NotDelivering),
                    Err(NotDelivering),
                    Ok(canceled.clone()),
                    Ok(canceled.clone()),
                ],
            ),
            (
                delivering(NOW + 1),
                [
                    Err(NotDue),
                    Ok(delivered.clone()),
                    Ok(retry.clone()),
                    Ok(failed.clone()),
                    Err(DeliveryInProgress),
                    Ok(canceled.clone()),
                ],
            ),
            (
                delivering(NOW),
                [
                    Ok(claimed),
                    Ok(delivered),
                    Ok(retry),
                    Ok(failed),
                    Err(DeliveryInProgress),
                    Ok(canceled.clone()),
                ],
            ),
            (
                in_state(State::Delivered { at }),
                [const { Err(Finished) }; 6],
            ),
            (in_state(State::Failed { at }), [const { Err(Finished) }; 6]),
            (
                in_state(State::Canceled { at }),
                [
                    Err(Finished),
                    Err(Finished),
                    Err(Finished),
                    Err(Finished),
                    Ok(State::Canceled { at }),
                    Ok(State::Canceled { at }),
                ],
            ),
        ];
        for (schedule, answers) in table {
            let transitions = [
                claim(),
                Transition::Accept,
                fail(),
                reject(),
                Transition::Cancel,
                Transition::Stop,
            ];
            for (transition, expected) in transitions.into_iter().zip(answers) {
                let context = format!("{transition:?} in {:?}", schedule.progress.state);
                let actual = schedule
                    .apply(transition, now)
                    .map(|next| next.progress.state);
                assert_eq!(actual, expected, "{context}");
            }
        }
    }

    #[test]
    fn a_claim_counts_as_an_attempt() {
        let claimed = scheduled(NOW).apply(claim(), seconds(NOW)).unwrap();
        assert_eq!(claimed.progress.attempts, 2);
    }

    #[test]
    fn the_age_of_a_late_request_counts_from_its_creation() {
        let mut schedule = scheduled(NOW);
        schedule.timing_since = seconds(NOW + 59);
        let max_age = schedule.request.retry.max_age();
        assert_eq!(schedule.deadline(), schedule.timing_since.plus(max_age));
    }

    #[test]
    fn an_expired_event_says_whether_it_may_have_arrived() {
        let error_of = |schedule: Schedule| {
            let too_late = schedule.deadline().plus(Duration::from_secs(1));
            schedule
                .apply(claim(), too_late)
                .unwrap()
                .progress
                .last_error
                .unwrap()
        };
        assert!(error_of(scheduled(NOW)).contains("before it could be delivered"));
        assert!(error_of(delivering(NOW)).contains("without a known outcome"));
    }

    #[test]
    fn acceptance_clears_the_error_of_an_earlier_attempt() {
        let mut schedule = delivering(NOW);
        schedule.progress = schedule.apply(fail(), seconds(NOW)).unwrap().progress;
        let error = schedule.progress.last_error.as_deref();
        assert_eq!(error, Some("status 503"));
        schedule.progress = schedule.apply(claim(), seconds(NOW + 2)).unwrap().progress;
        let accepted = schedule
            .apply(Transition::Accept, seconds(NOW + 3))
            .unwrap();
        assert_eq!(accepted.progress.last_error, None);
    }

    #[test]
    fn a_failure_is_final_when_no_attempts_are_left() {
        let mut schedule = delivering(NOW + 30);
        schedule.progress.attempts = schedule.request.retry.max_attempts();
        let failed = schedule.apply(fail(), seconds(NOW)).unwrap().progress;
        assert_eq!(failed.state, State::Failed { at: seconds(NOW) });
    }

    #[test]
    fn a_failure_is_final_when_the_retry_would_be_too_late() {
        let schedule = delivering(NOW + 30);
        let deadline = schedule.deadline();
        let fail_until = |retry_at| {
            let error = "status 503".to_owned();
            schedule
                .apply(Transition::Fail { error, retry_at }, seconds(NOW))
                .unwrap()
                .progress
                .state
        };
        assert_eq!(fail_until(deadline), State::Scheduled { due_at: deadline });
        assert_eq!(
            fail_until(deadline.plus(Duration::from_millis(1))),
            State::Failed { at: seconds(NOW) }
        );
    }

    #[test]
    fn a_lost_last_attempt_ends_in_failure() {
        let mut schedule = delivering(NOW);
        schedule.progress.attempts = schedule.request.retry.max_attempts();
        let failed = schedule.apply(claim(), seconds(NOW)).unwrap().progress;
        assert_eq!(failed.state, State::Failed { at: seconds(NOW) });
        assert_eq!(failed.attempts, schedule.progress.attempts);
    }

    #[test]
    fn an_event_that_is_too_old_is_not_attempted() {
        let schedule = scheduled(NOW);
        let too_late = schedule.deadline().plus(Duration::from_millis(1));
        let failed = schedule.apply(claim(), too_late).unwrap().progress;
        assert_eq!(failed.state, State::Failed { at: too_late });
        assert_eq!(failed.attempts, 1);
    }

    #[test]
    fn unfinished_schedules_have_a_due_time_and_finished_ones_do_not() {
        assert_eq!(scheduled(5).progress.due_at(), Some(seconds(5)));
        assert_eq!(delivering(6).progress.due_at(), Some(seconds(6)));
        assert_eq!(delivering(6).progress.finished_at(), None);
        let done = in_state(State::Delivered { at: seconds(7) });
        assert_eq!(done.progress.due_at(), None);
        assert_eq!(done.progress.finished_at(), Some(seconds(7)));
    }

    /// Runs every 5 minutes from 1000 on, each 5 seconds after its time.
    fn recurring() -> Schedule {
        let recurrence = Recurrence {
            rule: "rate(5 minutes)".to_owned().try_into().unwrap(),
            start: Some(seconds(NOW)),
            end: None,
            window_minutes: 1,
        };
        let mut schedule = test_schedule("s");
        schedule.request.timing = Timing::Recurring(recurrence);
        schedule.first_fire_at = seconds(NOW + 5);
        schedule.run_delay = Duration::from_secs(5);
        schedule.progress = Progress {
            run: Some(Run {
                time: seconds(NOW),
                last: None,
            }),
            ..Progress::waiting_until(seconds(NOW + 5))
        };
        schedule
    }

    fn after(schedule: &Schedule, transition: Transition, now: i64) -> Schedule {
        Schedule {
            progress: schedule.apply(transition, seconds(now)).unwrap().progress,
            ..schedule.clone()
        }
    }

    fn run_of(schedule: &Schedule) -> (i64, Option<PastRun>) {
        let run = schedule.progress.run.clone().unwrap();
        (run.time.as_seconds(), run.last)
    }

    #[test]
    fn a_schedule_knows_whether_its_last_events_were_accepted() {
        let first = after(&recurring(), claim(), NOW + 5);
        let event = first.event_id();
        assert!(!first.has_accepted(&event));
        assert!(after(&first, Transition::Accept, NOW + 6).has_accepted(&event));
        assert!(!after(&first, reject(), NOW + 6).has_accepted(&event));

        let once = delivering(NOW);
        let event = once.event_id();
        assert!(after(&once, Transition::Accept, NOW).has_accepted(&event));
        assert!(!after(&once, reject(), NOW).has_accepted(&event));
        assert!(!after(&once, Transition::Accept, NOW).has_accepted(&"other".to_owned().into()));
    }

    #[test]
    fn a_run_is_followed_by_the_next() {
        let first = after(&recurring(), claim(), NOW + 5);
        assert_eq!(first.event_id().as_str(), "ids-1000000");
        for (transition, error) in [
            (Transition::Accept, None),
            (reject(), Some("status 400".to_owned())),
        ] {
            let next = after(&first, transition, NOW + 6);
            let last = PastRun {
                time: seconds(NOW),
                attempts: 1,
                finished_at: seconds(NOW + 6),
                error,
            };
            assert_eq!(run_of(&next), (NOW + 300, Some(last)));
            assert_eq!(next.progress.due_at(), Some(seconds(NOW + 305)));
            assert_eq!(
                (next.progress.attempts, next.fire_at()),
                (0, seconds(NOW + 305))
            );
            assert_eq!(next.event_id().as_str(), "ids-1300000");
            assert!(!next.progress.is_retry());
        }
        let retry = after(&first, fail(), NOW + 1);
        assert_eq!(run_of(&retry), (NOW, None));
        assert!(retry.progress.is_retry());
    }

    #[test]
    fn a_run_gives_way_to_the_next() {
        let first = after(&recurring(), claim(), NOW + 5);
        assert_eq!(
            first.deadline(),
            Timestamp::from_millis((NOW + 305) * 1000 - 1)
        );
        let fail_until = |retry_at| {
            let error = "status 503".to_owned();
            after(&first, Transition::Fail { error, retry_at }, NOW + 200)
        };
        assert!(fail_until(first.deadline()).progress.is_retry());
        assert_eq!(run_of(&fail_until(seconds(NOW + 305))).0, NOW + 300);
    }

    /// After an outage of all servers, one claim gets the latest run going.
    #[test]
    fn only_the_latest_missed_run_is_made_up_for() {
        let schedule = recurring();
        let claimed = after(&schedule, claim(), NOW + 1000);
        let (time, last) = run_of(&claimed);
        assert_eq!((time, claimed.progress.attempts), (NOW + 900, 1));
        assert!(matches!(claimed.progress.state, State::Delivering { .. }));
        assert!(last.unwrap().error.unwrap().contains("expired"));

        // The run has not fired yet, although its time has come.
        let claimed = after(&schedule, claim(), NOW + 903);
        assert_eq!(run_of(&claimed).0, NOW + 600);
    }

    /// Otherwise a hundred schedules with a paused endpoint would all have to wait for
    /// their turn to try it, and only then learn that a run had failed.
    #[test]
    fn a_run_that_is_over_during_a_pause_ends_without_an_attempt_of_the_next() {
        let claim = Transition::Claim(Claim {
            until: seconds(NOW + 1000),
            claim_id: "new".to_owned().into(),
            was_paused: true,
        });
        let ended = after(&recurring(), claim.clone(), NOW + 305);
        assert_eq!((run_of(&ended).0, ended.progress.attempts), (NOW + 300, 0));
        assert_eq!(told(&ended).unwrap().0, NOW + 305);
        assert_eq!(ended.progress.due_at(), Some(seconds(NOW + 305)));
        // The next one is not over, and gets its attempt when it is its turn.
        let next = after(&ended, claim, NOW + 306);
        assert_eq!((run_of(&next).0, next.progress.attempts), (NOW + 300, 1));
    }

    #[test]
    fn a_missed_run_that_is_too_old_is_left_out() {
        let mut schedule = recurring();
        let Timing::Recurring(recurrence) = &mut schedule.request.timing else {
            panic!("it is recurring");
        };
        recurrence.rule = "rate(1 day)".to_owned().try_into().unwrap();
        // The oldest that an event may be is an hour.
        let day = 24 * 60 * 60;
        let late = after(&schedule, claim(), NOW + 5 + 2 * day + 3600);
        assert_eq!(run_of(&late).0, NOW + 2 * day);
        assert_eq!(late.progress.attempts, 1);
        let too_late = after(&schedule, claim(), NOW + 5 + 2 * day + 3601);
        assert_eq!(run_of(&too_late).0, NOW + 3 * day);
        assert_eq!(too_late.progress.attempts, 0);
    }

    #[test]
    fn runs_that_are_left_out_are_counted() {
        let mut schedule = recurring();
        let left_out = |schedule: &Schedule, transition, now| {
            let next = schedule.apply(transition, seconds(now)).unwrap();
            next.ended.map_or(0, |run| run.left_out)
        };
        // Those at 300 and 600, since the one at 900 is made up for.
        assert_eq!(left_out(&schedule, claim(), NOW + 1000), 2);
        assert_eq!(left_out(&schedule, claim(), NOW + 903), 1);
        assert_eq!(left_out(&schedule, claim(), NOW + 305), 0);
        // It would take years to go through all of them.
        assert_eq!(
            left_out(&schedule, claim(), NOW + 100_000_000_000),
            MOST_LEFT_OUT
        );
        let first = after(&schedule, claim(), NOW + 5);
        for transition in [Transition::Accept, fail(), reject()] {
            assert_eq!(left_out(&first, transition, NOW + 6), 0);
        }

        // All that remain are too old, so the schedule ends without them.
        let Timing::Recurring(recurrence) = &mut schedule.request.timing else {
            panic!("it is recurring");
        };
        recurrence.end = Some(seconds(NOW + 900));
        let ended = after(&schedule, claim(), NOW + 10_000);
        assert!(matches!(ended.progress.state, State::Failed { .. }));
        assert_eq!(left_out(&schedule, claim(), NOW + 10_000), 3);
    }

    /// What the tenant is told: when it got into the list, the time of the run, its
    /// attempts, and how many runs were missed.
    fn told(schedule: &Schedule) -> Option<(i64, i64, u32, u32)> {
        let failure = schedule.latest_failure()?;
        Some((
            schedule.progress.failed_at()?.as_seconds(),
            failure.time.as_seconds(),
            failure.attempts,
            failure.missed_runs,
        ))
    }

    #[test]
    fn a_run_that_fails_or_is_missed_gets_its_schedule_into_the_list_of_failures() {
        let first = after(&recurring(), claim(), NOW + 5);
        let accepted = after(&first, Transition::Accept, NOW + 6);
        let retried = after(&first, fail(), NOW + 6);
        assert_eq!((told(&accepted), told(&retried)), (None, None));
        let rejected = after(&first, reject(), NOW + 6);
        assert_eq!(told(&rejected), Some((NOW + 6, NOW, 1, 0)));

        // The run at 0 went well. Nobody was there for those at 300 and 600.
        let late = after(&first, Transition::Accept, NOW + 1000);
        assert_eq!(told(&late), Some((NOW + 1000, NOW + 600, 0, 2)));
        // Nobody was there for the run at 0 either.
        let made_up = after(&recurring(), claim(), NOW + 1000);
        assert_eq!(told(&made_up), Some((NOW + 1000, NOW + 600, 0, 3)));
        assert_eq!(made_up.latest_failure().unwrap().error.as_deref(), {
            Some("the event expired before it could be delivered")
        });

        // It stays in the list when it works again, and the next failure is news.
        let next = after(&made_up, Transition::Accept, NOW + 1001);
        assert_eq!(told(&next), told(&made_up));
        let again = after(&next, claim(), NOW + 1205);
        let again = after(&again, reject(), NOW + 1206);
        assert_eq!(told(&again), Some((NOW + 1206, NOW + 1200, 1, 0)));
        // It is no news if the run after that fails as well.
        let still = after(&again, claim(), NOW + 1505);
        let still = after(&still, reject(), NOW + 1506);
        assert_eq!(told(&still), Some((NOW + 1206, NOW + 1500, 1, 0)));

        let canceled = after(&still, Transition::Cancel, NOW + 1507);
        assert_eq!(told(&canceled), None);
    }

    /// Nothing else tells about the runs of a schedule that has ended.
    #[test]
    fn the_last_failure_of_a_schedule_that_has_ended_is_in_the_list() {
        let mut schedule = recurring();
        let Timing::Recurring(recurrence) = &mut schedule.request.timing else {
            panic!("it is recurring");
        };
        recurrence.end = Some(seconds(NOW + 900));
        let ended = after(&schedule, claim(), NOW + 10_000);
        assert_eq!(told(&ended), Some((NOW + 10_000, NOW + 900, 0, 4)));
        let first = after(&schedule, claim(), NOW + 5);
        let ended = after(&first, Transition::Accept, NOW + 10_000);
        assert!(matches!(ended.progress.state, State::Delivered { .. }));
        assert_eq!(told(&ended), Some((NOW + 10_000, NOW + 900, 0, 3)));

        let once = after(&delivering(NOW), reject(), NOW + 1);
        assert_eq!(told(&once), Some((NOW + 1, NOW, 1, 0)));
    }

    #[test]
    fn a_failure_after_an_update_is_news() {
        let first = after(&recurring(), claim(), NOW + 5);
        let failed = after(&first, reject(), NOW + 6);
        let request = failed.request.clone();
        let same_times = failed.with_request(request.clone()).unwrap();
        let other_times = failed.with_timing(request, &first_run(NOW + 300), seconds(NOW + 7));
        for updated in [same_times, other_times] {
            assert_eq!(told(&updated), told(&failed));
            let fires_at = updated.fire_at().as_seconds();
            let next = after(&updated, claim(), fires_at);
            let next = after(&next, reject(), fires_at + 1);
            assert_eq!(told(&next).unwrap().0, fires_at + 1);
        }
    }

    #[test]
    fn the_end_of_a_run_comes_with_its_own_error() {
        let mut schedule = recurring();
        let first = after(&schedule, claim(), NOW + 5);
        let end = |before: &Schedule, transition, now| {
            let ended = before.apply(transition, seconds(now)).unwrap().ended;
            ended.map(|run| run.error.map_or(Ok(()), Err))
        };
        assert_eq!(end(&schedule, claim(), NOW + 5), None);
        assert_eq!(end(&first, fail(), NOW + 6), None);
        assert_eq!(end(&first, Transition::Accept, NOW + 6), Some(Ok(())));
        let rejected = Some(Err("status 400".to_owned()));
        assert_eq!(end(&first, reject(), NOW + 6), rejected);

        // The last run, after one that failed in another way.
        let Timing::Recurring(recurrence) = &mut schedule.request.timing else {
            panic!("it is recurring");
        };
        recurrence.end = Some(seconds(NOW + 300));
        let first = after(&schedule, claim(), NOW + 5);
        let second = after(&first, reject(), NOW + 6);
        let ended = end(&second, claim(), NOW + 10_000).unwrap().unwrap_err();
        assert!(ended.contains("expired"), "{ended}");
    }

    #[test]
    fn the_last_run_decides_how_a_schedule_ends() {
        let mut schedule = recurring();
        let Timing::Recurring(recurrence) = &mut schedule.request.timing else {
            panic!("it is recurring");
        };
        recurrence.end = Some(seconds(NOW + 299));
        let only = after(&schedule, claim(), NOW + 5);
        let at = seconds(NOW + 6);
        let ends_in = |transition| after(&only, transition, NOW + 6).progress.state;
        assert_eq!(ends_in(Transition::Accept), State::Delivered { at });
        assert_eq!(ends_in(reject()), State::Failed { at });
    }

    #[test]
    fn a_recurring_schedule_can_be_canceled_during_a_run() {
        let running = after(&recurring(), claim(), NOW + 5);
        let canceled = after(&running, Transition::Cancel, NOW + 6);
        let at = seconds(NOW + 6);
        assert_eq!(canceled.progress.state, State::Canceled { at });
        assert_eq!(
            canceled.apply(Transition::Accept, at),
            Err(Refusal::Finished)
        );
    }

    /// Older releases have to be able to read schedules that run once.
    #[test]
    fn the_stored_form_of_a_schedule_that_runs_once_has_nothing_new() {
        let schedule = test_schedule("s");
        let stored = serde_json::to_value((&schedule.request, &schedule.progress)).unwrap();
        assert_eq!(stored[0]["window"]["start"], 1_000_000);
        assert_eq!(stored[0].get("recurrence"), None);
        assert_eq!(stored[1].get("run"), None);
        let recurring = recurring();
        let stored = serde_json::to_string(&recurring.request).unwrap();
        assert!(!stored.contains(r#""window":"#));
        let read: Request = serde_json::from_str(&stored).unwrap();
        assert_eq!(read, recurring.request);
    }

    #[test]
    fn only_what_can_still_change_can_be_updated() {
        let at = seconds(NOW);
        for (schedule, expected) in [
            (scheduled(NOW), Ok(())),
            (delivering(NOW), Err(Refusal::DeliveryInProgress)),
            (in_state(State::Delivered { at }), Err(Refusal::Finished)),
            (in_state(State::Failed { at }), Err(Refusal::Finished)),
            (in_state(State::Canceled { at }), Err(Refusal::Finished)),
            (after(&recurring(), claim(), NOW + 5), Ok(())),
        ] {
            assert_eq!(schedule.check_update(), expected, "{schedule:?}");
        }
    }

    #[test]
    fn an_update_with_the_same_timing_leaves_the_run_as_it_is() {
        let first = after(&recurring(), claim(), NOW + 5);
        let retry = after(&first, fail(), NOW + 6);
        let mut request = retry.request.clone();
        request.target.input = "new".to_owned();
        request.retry.max_retries = 0;
        assert!(retry.has_timing_of(&request));
        let updated = retry.with_request(request).unwrap();
        assert_eq!(updated.progress, retry.progress);
        assert_eq!(updated.event_id(), retry.event_id());

        // It has had its only attempt.
        let next = after(&updated, claim(), NOW + 10);
        let last = run_of(&next).1.unwrap();
        assert_eq!(last.error.unwrap(), "an update left no attempts");
    }

    #[test]
    fn a_new_end_leaves_the_run_as_it_is_unless_it_is_before_the_run() {
        let schedule = recurring();
        let ending_at = |end: i64| {
            let mut request = schedule.request.clone();
            if let Timing::Recurring(recurrence) = &mut request.timing {
                recurrence.end = Some(seconds(end));
            }
            assert!(schedule.has_timing_of(&request));
            schedule.with_request(request)
        };
        assert_eq!(ending_at(NOW - 1), Err(WindowError::NeverRuns));
        let last_run = ending_at(NOW).unwrap();
        assert_eq!(last_run.progress, schedule.progress);
        assert_eq!(last_run.event_id(), schedule.event_id());
        let delivered = after(
            &after(&last_run, claim(), NOW + 5),
            Transition::Accept,
            NOW + 6,
        );
        assert!(delivered.progress.finished_at().is_some());
    }

    #[test]
    fn runs_that_an_update_leaves_out_are_counted() {
        let schedule = recurring();
        let left_out = |schedule: &Schedule, first: Option<i64>, now: i64| {
            let first = FirstRun {
                fire_at: seconds(first.unwrap_or(now)),
                delay: Duration::ZERO,
                time: first.map(seconds),
            };
            let updated = schedule.with_timing(schedule.request.clone(), &first, seconds(now));
            schedule.left_out_by_update(&updated, seconds(now))
        };
        // Its time has not come, so the caller has only moved it.
        assert_eq!(left_out(&schedule, Some(NOW + 900), NOW - 1), 0);
        assert_eq!(left_out(&schedule, Some(NOW + 900), NOW), 1);
        // The new timing has the same run.
        assert_eq!(left_out(&schedule, Some(NOW), NOW), 0);
        // The new timing runs once.
        assert_eq!(left_out(&schedule, None, NOW + 1), 1);
        // Two more have come due, and nothing was attempted.
        assert_eq!(left_out(&schedule, Some(NOW + 900), NOW + 600), 3);
        // One that had an attempt is not left out.
        let retry = after(&after(&schedule, claim(), NOW + 5), fail(), NOW + 6);
        assert_eq!(left_out(&retry, Some(NOW + 900), NOW + 7), 0);
        // The timing stays, and so does the run.
        let updated = schedule.with_request(schedule.request.clone()).unwrap();
        assert_eq!(schedule.left_out_by_update(&updated, seconds(NOW + 1)), 0);
    }

    #[test]
    fn a_new_timing_waits_for_the_attempt_in_progress() {
        let mut schedule = recurring();
        schedule.progress = after(&schedule, claim(), NOW + 5).progress;
        let first = FirstRun {
            fire_at: seconds(NOW + 10),
            delay: Duration::ZERO,
            time: Some(seconds(NOW + 10)),
        };
        let mut request = schedule.request.clone();
        request.zone = crate::test_support::zone("Europe/Berlin");
        assert!(!schedule.has_timing_of(&request));
        let updated = schedule.with_timing(request, &first, seconds(NOW + 8));
        assert_eq!(updated.progress.due_at(), Some(seconds(NOW + 30)));
        assert_eq!(updated.progress.attempts, 0);
        assert_eq!(updated.timing_since, seconds(NOW + 8));
        assert_eq!(updated.created_at, schedule.created_at);
        assert_eq!(updated.id, schedule.id);
    }

    fn first_run(time: i64) -> FirstRun {
        FirstRun {
            fire_at: seconds(time),
            delay: Duration::ZERO,
            time: Some(seconds(time)),
        }
    }

    /// Changes the times twice during an attempt whose claim runs out at 1030.
    /// The run at `time` is the first of the new times.
    fn updated_twice_during_an_attempt(time: i64) -> Schedule {
        let running = after(&recurring(), claim(), NOW + 5);
        let request = running.request.clone();
        let once = running.with_timing(request.clone(), &first_run(NOW + 6), seconds(NOW + 6));
        once.with_timing(request, &first_run(time), seconds(NOW + 7))
    }

    #[test]
    fn a_second_new_timing_waits_for_the_attempt_in_progress() {
        for (time, due_at) in [(NOW + 7, NOW + 30), (NOW + 60, NOW + 60)] {
            let updated = updated_twice_during_an_attempt(time);
            assert_eq!(updated.progress.due_at(), Some(seconds(due_at)));
            assert_eq!(updated.progress.attempts, 0);
        }
    }

    #[test]
    fn a_replaced_run_becomes_the_last_one_when_its_attempt_ends() {
        let updated = updated_twice_during_an_attempt(NOW + 60);
        let new = ClaimId::from("new".to_owned());
        for (outcome, error) in [
            (Transition::Accept, None),
            (fail(), Some("status 503".to_owned())),
            (reject(), Some("status 400".to_owned())),
        ] {
            let progress = updated.end_attempt(&new, outcome, seconds(NOW + 9));
            let progress = progress.unwrap().progress;
            assert_eq!(progress.state, updated.progress.state);
            assert_eq!((progress.attempts, &progress.replaced), (0, &None));
            let last = PastRun {
                time: seconds(NOW),
                attempts: 1,
                finished_at: seconds(NOW + 9),
                error,
            };
            let run = progress.run.clone().unwrap();
            assert_eq!((run.time, run.last), (seconds(NOW + 60), Some(last)));

            // Nothing is in progress any more, so the next update need not wait.
            let ended = Schedule {
                progress,
                ..updated.clone()
            };
            let request = ended.request.clone();
            let again = ended.with_timing(request, &first_run(NOW + 10), seconds(NOW + 10));
            assert_eq!(again.progress.due_at(), Some(seconds(NOW + 10)));
        }

        let other = ClaimId::from("old".to_owned());
        let at = seconds(NOW + 9);
        assert_eq!(updated.end_attempt(&other, Transition::Accept, at), None);
        let canceled = after(&updated, Transition::Cancel, NOW + 8);
        assert_eq!(canceled.progress.replaced, None);
        assert_eq!(canceled.end_attempt(&new, Transition::Accept, at), None);
    }

    #[test]
    fn a_replaced_run_without_a_known_outcome_says_so() {
        let updated = updated_twice_during_an_attempt(NOW + 60);
        let claimed = after(&updated, claim(), NOW + 60);
        assert_eq!(claimed.progress.replaced, None);
        assert_eq!(claimed.progress.attempts, 1);
        let last = run_of(&claimed).1.unwrap();
        assert_eq!((last.time, last.attempts), (seconds(NOW), 1));
        assert_eq!(last.finished_at, seconds(NOW + 30));
        assert_eq!(last.error.as_deref(), Some(UNKNOWN_OUTCOME));
    }
}
