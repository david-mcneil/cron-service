use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::{Position, Url};

use super::{ClaimId, EventId, Name, Recurrence, RetryPolicy, Timestamp, Window, Zone};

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Timing {
    /// One event, at some moment in the window.
    Once(Window),
    Recurring(Recurrence),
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
        &self.url[Position::BeforeHost..Position::AfterPort]
    }
}

/// One event to deliver, or one that is delivered again and again. Each
/// delivery, with all its attempts, is a run. Runs of one schedule never
/// overlap.
///
/// Only `progress` changes after the schedule has been created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    pub tenant: Name,
    pub name: Name,
    pub request: Request,
    /// Identifies the create call, so that a repeat of it is recognised.
    pub client_token: Option<String>,
    /// Identifies the schedule. See [`Schedule::run_id`] for what receivers get.
    pub event_id: EventId,
    pub created_at: Timestamp,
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
    Cancelled {
        at: Timestamp,
    },
}

/// Everything that can happen to a schedule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// A server found the schedule due and wants to attempt delivery.
    Claim { until: Timestamp, claim_id: ClaimId },
    /// The target accepted the event.
    Accept,
    /// The attempt failed and may be repeated at `retry_at`.
    Fail { error: String, retry_at: Timestamp },
    /// The attempt failed in a way that a retry cannot fix.
    Reject { error: String },
    /// The caller no longer wants the event.
    Cancel,
}

/// Why an event does not apply to a schedule in its current state.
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
    /// Returns the progress of the schedule after `event`. Every event has an
    /// answer in every state.
    pub fn apply(&self, event: Event, now: Timestamp) -> Result<Progress, Refusal> {
        let progress = &self.progress;
        match (&progress.state, event) {
            (State::Scheduled { due_at: next }, Event::Claim { until, claim_id })
            | (
                State::Delivering {
                    claimed_until: next,
                    ..
                },
                Event::Claim { until, claim_id },
            ) => {
                if now < *next {
                    return Err(Refusal::NotDue);
                }
                Ok(self.start_attempt(until, claim_id, now))
            }

            (State::Delivering { .. }, Event::Accept) => Ok(self.end_run(None, now)),
            (State::Delivering { .. }, Event::Fail { error, retry_at }) => {
                let can_retry = progress.attempts < self.request.retry.max_attempts()
                    && retry_at <= self.deadline();
                if can_retry {
                    Ok(progress.with_error(error, State::Scheduled { due_at: retry_at }))
                } else {
                    Ok(self.end_run(Some(error), now))
                }
            }
            (State::Delivering { .. }, Event::Reject { error }) => {
                Ok(self.end_run(Some(error), now))
            }
            (
                State::Scheduled { .. },
                Event::Accept | Event::Fail { .. } | Event::Reject { .. },
            ) => Err(Refusal::NotDelivering),

            (State::Scheduled { .. }, Event::Cancel) => {
                Ok(progress.with_state(State::Cancelled { at: now }))
            }
            // Ends all later runs. The present one may still arrive. Waiting for
            // it could take many tries if the schedule runs often.
            (State::Delivering { .. }, Event::Cancel) if progress.run.is_some() => {
                Ok(progress.with_state(State::Cancelled { at: now }))
            }
            // The target may have the event already, so it would be wrong to
            // tell the caller that it was cancelled.
            (State::Delivering { .. }, Event::Cancel) => Err(Refusal::DeliveryInProgress),
            // The caller repeated a cancellation that had worked.
            (State::Cancelled { .. }, Event::Cancel) => Ok(progress.clone()),

            (State::Delivered { .. } | State::Failed { .. } | State::Cancelled { .. }, _) => {
                Err(Refusal::Finished)
            }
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
    /// recognise repeats. Every run has another one.
    pub fn run_id(&self) -> EventId {
        match &self.progress.run {
            Some(run) => format!("{}-{}", self.event_id, run.time.as_seconds()).into(),
            None => self.event_id.clone(),
        }
    }

    /// The last moment at which an attempt may start. The age of an event that
    /// was created after its fire time counts from its creation, or it could be
    /// too old as soon as it is accepted.
    ///
    /// A run also gives way to the next one. Otherwise a target that is down
    /// for a while would get more and more runs to catch up with.
    pub fn deadline(&self) -> Timestamp {
        let start = self.fire_at().max(self.created_at);
        let oldest = start.plus(self.request.retry.max_age());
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
                recurrence.next_after(after, self.created_at, self.request.zone)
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

    /// Ends the present run, and with it the schedule if there is no other one.
    fn end_run(&self, error: Option<String>, now: Timestamp) -> Progress {
        let progress = &self.progress;
        if let Some(run) = &progress.run
            && let Some(time) = self.time_after(run, now)
        {
            let last = PastRun {
                time: run.time,
                attempts: progress.attempts,
                finished_at: now,
                error,
            };
            return Progress {
                run: Some(Run {
                    time,
                    last: Some(last),
                }),
                ..Progress::waiting_until(time.plus(self.run_delay))
            };
        }
        let state = match error {
            Some(_) => State::Failed { at: now },
            None => State::Delivered { at: now },
        };
        Progress {
            last_error: error,
            ..progress.with_state(state)
        }
    }

    fn start_attempt(&self, until: Timestamp, claim_id: ClaimId, now: Timestamp) -> Progress {
        let progress = &self.progress;
        // Attempts are counted when they start. A delivery that crashes its
        // server every time therefore still runs out of attempts.
        let error = if progress.attempts >= self.request.retry.max_attempts() {
            "the last attempt ended without a known outcome"
        } else if now > self.deadline() {
            match progress.state {
                State::Delivering { .. } => {
                    "the last attempt ended without a known outcome, and it is too late for another"
                }
                _ => "the event expired before it could be delivered",
            }
        } else {
            return Progress {
                attempts: progress.attempts + 1,
                ..progress.with_state(State::Delivering {
                    claimed_until: until,
                    claim_id,
                })
            };
        };
        let ended = self.end_run(Some(error.to_owned()), now);
        match ended.state {
            // The next run has fired as well. It is neither too old nor has it
            // been attempted, so this goes no deeper.
            State::Scheduled { due_at } if due_at <= now => Self {
                progress: ended,
                ..self.clone()
            }
            .start_attempt(until, claim_id, now),
            _ => ended,
        }
    }
}

impl Progress {
    /// Nothing has been attempted yet.
    pub fn waiting_until(due_at: Timestamp) -> Self {
        Self {
            attempts: 0,
            last_error: None,
            state: State::Scheduled { due_at },
            run: None,
        }
    }

    /// Why the run before the present one failed.
    pub fn last_run_error(&self) -> Option<&str> {
        self.run.as_ref()?.last.as_ref()?.error.as_deref()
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
            State::Delivered { .. } | State::Failed { .. } | State::Cancelled { .. } => None,
        }
    }

    pub fn finished_at(&self) -> Option<Timestamp> {
        match self.state {
            State::Delivered { at } | State::Failed { at } | State::Cancelled { at } => Some(at),
            State::Scheduled { .. } | State::Delivering { .. } => None,
        }
    }

    fn with_state(&self, state: State) -> Self {
        Self {
            state,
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

    fn claim() -> Event {
        Event::Claim {
            until: seconds(NOW + 30),
            claim_id: "new".to_owned().into(),
        }
    }

    fn fail() -> Event {
        Event::Fail {
            error: "status 503".into(),
            retry_at: seconds(NOW + 2),
        }
    }

    fn reject() -> Event {
        Event::Reject {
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

    /// The whole table: each state against each event, in the order claim,
    /// accept, fail, reject, cancel.
    #[test]
    fn every_event_has_an_answer_in_every_state() {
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
        let cancelled = State::Cancelled { at: now };

        use Refusal::*;
        let table = [
            (
                scheduled(NOW + 1),
                [
                    Err(NotDue),
                    Err(NotDelivering),
                    Err(NotDelivering),
                    Err(NotDelivering),
                    Ok(cancelled.clone()),
                ],
            ),
            (
                scheduled(NOW),
                [
                    Ok(claimed.clone()),
                    Err(NotDelivering),
                    Err(NotDelivering),
                    Err(NotDelivering),
                    Ok(cancelled),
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
                ],
            ),
            (
                in_state(State::Delivered { at }),
                [const { Err(Finished) }; 5],
            ),
            (in_state(State::Failed { at }), [const { Err(Finished) }; 5]),
            (
                in_state(State::Cancelled { at }),
                [
                    Err(Finished),
                    Err(Finished),
                    Err(Finished),
                    Err(Finished),
                    Ok(State::Cancelled { at }),
                ],
            ),
        ];
        for (schedule, answers) in table {
            let events = [claim(), Event::Accept, fail(), reject(), Event::Cancel];
            for (event, expected) in events.into_iter().zip(answers) {
                let context = format!("{event:?} in {:?}", schedule.progress.state);
                let actual = schedule.apply(event, now).map(|next| next.state);
                assert_eq!(actual, expected, "{context}");
            }
        }
    }

    #[test]
    fn a_claim_counts_as_an_attempt() {
        let claimed = scheduled(NOW).apply(claim(), seconds(NOW)).unwrap();
        assert_eq!(claimed.attempts, 2);
    }

    #[test]
    fn the_age_of_a_late_request_counts_from_its_creation() {
        let mut schedule = scheduled(NOW);
        schedule.created_at = seconds(NOW + 59);
        let max_age = schedule.request.retry.max_age();
        assert_eq!(schedule.deadline(), schedule.created_at.plus(max_age));
    }

    #[test]
    fn an_expired_event_says_whether_it_may_have_arrived() {
        let error_of = |schedule: Schedule| {
            let too_late = schedule.deadline().plus(Duration::from_secs(1));
            schedule
                .apply(claim(), too_late)
                .unwrap()
                .last_error
                .unwrap()
        };
        assert!(error_of(scheduled(NOW)).contains("before it could be delivered"));
        assert!(error_of(delivering(NOW)).contains("without a known outcome"));
    }

    #[test]
    fn acceptance_clears_the_error_of_an_earlier_attempt() {
        let mut schedule = delivering(NOW);
        schedule.progress = schedule.apply(fail(), seconds(NOW)).unwrap();
        let error = schedule.progress.last_error.as_deref();
        assert_eq!(error, Some("status 503"));
        schedule.progress = schedule.apply(claim(), seconds(NOW + 2)).unwrap();
        let accepted = schedule.apply(Event::Accept, seconds(NOW + 3)).unwrap();
        assert_eq!(accepted.last_error, None);
    }

    #[test]
    fn a_failure_is_final_when_no_attempts_are_left() {
        let mut schedule = delivering(NOW + 30);
        schedule.progress.attempts = schedule.request.retry.max_attempts();
        let failed = schedule.apply(fail(), seconds(NOW)).unwrap();
        assert_eq!(failed.state, State::Failed { at: seconds(NOW) });
    }

    #[test]
    fn a_failure_is_final_when_the_retry_would_be_too_late() {
        let schedule = delivering(NOW + 30);
        let deadline = schedule.deadline();
        let fail_until = |retry_at| {
            let error = "status 503".to_owned();
            schedule
                .apply(Event::Fail { error, retry_at }, seconds(NOW))
                .unwrap()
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
        let failed = schedule.apply(claim(), seconds(NOW)).unwrap();
        assert_eq!(failed.state, State::Failed { at: seconds(NOW) });
        assert_eq!(failed.attempts, schedule.progress.attempts);
    }

    #[test]
    fn an_event_that_is_too_old_is_not_attempted() {
        let schedule = scheduled(NOW);
        let too_late = schedule.deadline().plus(Duration::from_millis(1));
        let failed = schedule.apply(claim(), too_late).unwrap();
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

    fn after(schedule: &Schedule, event: Event, now: i64) -> Schedule {
        Schedule {
            progress: schedule.apply(event, seconds(now)).unwrap(),
            ..schedule.clone()
        }
    }

    fn run_of(schedule: &Schedule) -> (i64, Option<PastRun>) {
        let run = schedule.progress.run.clone().unwrap();
        (run.time.as_seconds(), run.last)
    }

    #[test]
    fn a_run_is_followed_by_the_next() {
        let first = after(&recurring(), claim(), NOW + 5);
        assert_eq!(first.run_id().as_str(), "event-s-1000");
        for (event, error) in [
            (Event::Accept, None),
            (reject(), Some("status 400".to_owned())),
        ] {
            let next = after(&first, event, NOW + 6);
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
            assert_eq!(next.run_id().as_str(), "event-s-1300");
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
            after(&first, Event::Fail { error, retry_at }, NOW + 200)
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

    #[test]
    fn a_missed_run_that_is_too_old_is_left_out() {
        let mut schedule = recurring();
        let Timing::Recurring(recurrence) = &mut schedule.request.timing else {
            unreachable!();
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
    fn the_last_run_decides_how_a_schedule_ends() {
        let mut schedule = recurring();
        let Timing::Recurring(recurrence) = &mut schedule.request.timing else {
            unreachable!();
        };
        recurrence.end = Some(seconds(NOW + 299));
        let only = after(&schedule, claim(), NOW + 5);
        let at = seconds(NOW + 6);
        let ends_in = |event| after(&only, event, NOW + 6).progress.state;
        assert_eq!(ends_in(Event::Accept), State::Delivered { at });
        assert_eq!(ends_in(reject()), State::Failed { at });
    }

    #[test]
    fn a_recurring_schedule_can_be_cancelled_during_a_run() {
        let running = after(&recurring(), claim(), NOW + 5);
        let cancelled = after(&running, Event::Cancel, NOW + 6);
        let at = seconds(NOW + 6);
        assert_eq!(cancelled.progress.state, State::Cancelled { at });
        assert_eq!(cancelled.apply(Event::Accept, at), Err(Refusal::Finished));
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
}
