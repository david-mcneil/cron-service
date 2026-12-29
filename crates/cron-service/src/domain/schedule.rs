use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

use super::{Name, RetryPolicy, Timestamp, Window};

/// How long before its deadline a postponed event gets its last chance.
const LAST_CHANCE: Duration = Duration::from_secs(10);

/// What a caller asked for.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub window: Window,
    pub target: Target,
    pub retry: RetryPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub url: Url,
    /// Sent as the request body, unchanged.
    pub input: String,
}

/// One event to deliver, and how far its delivery has got.
///
/// This is also the stored form. A server that meets a field it does not know
/// refuses to read the schedule. Ignoring the field would erase it, because
/// every change writes the whole schedule back.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    pub tenant: Name,
    pub name: Name,
    pub request: Request,
    /// Identifies the create call, so that a repeat of it is recognised.
    pub client_token: Option<String>,
    /// Sent with every attempt, so that the receiver can recognise repeats.
    pub event_id: String,
    pub created_at: Timestamp,
    /// The moment picked within the window. It does not change on a retry.
    pub fire_at: Timestamp,
    /// How many attempts have started.
    pub attempts: u32,
    pub last_error: Option<String>,
    pub state: State,
}

/// `Scheduled` and `Delivering` are the states with work left to do, and both
/// carry the time at which a worker has to look at the schedule next. A
/// delivery whose worker crashed therefore comes due again like any other.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum State {
    /// Waiting for its first attempt or for a retry.
    Scheduled {
        due_at: Timestamp,
    },
    /// A worker has claimed the schedule and may be calling the target. After
    /// `claimed_until`, any worker may claim it again.
    Delivering {
        claimed_until: Timestamp,
        /// New for every claim. A worker that got no answer to its claim can
        /// tell from this whether the claim was stored.
        claim_id: String,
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
    /// A worker found the schedule due and wants to attempt delivery.
    Claim { until: Timestamp, claim_id: String },
    /// A worker found the schedule due but has no capacity for its tenant. An
    /// event close to its deadline is put off for less than `until`, so that
    /// waiting does not make it expire.
    Postpone { until: Timestamp },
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
    /// Returns the schedule as it is after `event`. Every event has an answer
    /// in every state.
    pub fn apply(&self, event: Event, now: Timestamp) -> Result<Self, Refusal> {
        match (&self.state, event) {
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

            (State::Scheduled { due_at }, Event::Postpone { until }) => {
                if now < *due_at {
                    return Err(Refusal::NotDue);
                }
                Ok(self.with_state(State::Scheduled {
                    due_at: self.postpone_until(until, now),
                }))
            }
            // The state stays `Delivering` because the outcome of the last
            // attempt is still unknown.
            (
                State::Delivering {
                    claimed_until,
                    claim_id,
                },
                Event::Postpone { until },
            ) => {
                if now < *claimed_until {
                    return Err(Refusal::NotDue);
                }
                Ok(self.with_state(State::Delivering {
                    claimed_until: self.postpone_until(until, now),
                    claim_id: claim_id.clone(),
                }))
            }

            (State::Delivering { .. }, Event::Accept) => Ok(Self {
                last_error: None,
                ..self.with_state(State::Delivered { at: now })
            }),
            (State::Delivering { .. }, Event::Fail { error, retry_at }) => {
                let can_retry = self.attempts < self.request.retry.max_attempts()
                    && retry_at <= self.deadline();
                let state = if can_retry {
                    State::Scheduled { due_at: retry_at }
                } else {
                    State::Failed { at: now }
                };
                Ok(self.with_error(error, state))
            }
            (State::Delivering { .. }, Event::Reject { error }) => {
                Ok(self.with_error(error, State::Failed { at: now }))
            }
            (
                State::Scheduled { .. },
                Event::Accept | Event::Fail { .. } | Event::Reject { .. },
            ) => Err(Refusal::NotDelivering),

            (State::Scheduled { .. }, Event::Cancel) => {
                Ok(self.with_state(State::Cancelled { at: now }))
            }
            // The target may have the event already, so it would be wrong to
            // tell the caller that it was cancelled.
            (State::Delivering { .. }, Event::Cancel) => Err(Refusal::DeliveryInProgress),
            // The caller repeated a cancellation that had worked.
            (State::Cancelled { .. }, Event::Cancel) => Ok(self.clone()),

            (State::Delivered { .. } | State::Failed { .. } | State::Cancelled { .. }, _) => {
                Err(Refusal::Finished)
            }
        }
    }

    /// When a worker has to look at the schedule next. `None` once it has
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

    /// The last moment at which an attempt may start. The age of an event that
    /// was created after its fire time counts from its creation, or it could be
    /// too old as soon as it is accepted.
    pub fn deadline(&self) -> Timestamp {
        let start = self.fire_at.max(self.created_at);
        start.plus(self.request.retry.max_age())
    }

    fn postpone_until(&self, until: Timestamp, now: Timestamp) -> Timestamp {
        let last_chance = self.deadline().minus(LAST_CHANCE);
        // Once that has passed too, a short wait still avoids a write per poll.
        until.min(last_chance.max(now.plus(Duration::from_secs(1))))
    }

    fn start_attempt(&self, until: Timestamp, claim_id: String, now: Timestamp) -> Self {
        // Attempts are counted when they start. A delivery that crashes its
        // worker every time therefore still runs out of attempts.
        if self.attempts >= self.request.retry.max_attempts() {
            return self.with_error(
                "the last attempt ended without a known outcome".to_owned(),
                State::Failed { at: now },
            );
        }
        if now > self.deadline() {
            let error = match self.state {
                State::Delivering { .. } => {
                    "the last attempt ended without a known outcome, and it is too late for another"
                }
                _ => "the event expired before it could be delivered",
            };
            return self.with_error(error.to_owned(), State::Failed { at: now });
        }
        Self {
            attempts: self.attempts + 1,
            ..self.with_state(State::Delivering {
                claimed_until: until,
                claim_id,
            })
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
            attempts: 1,
            fire_at: seconds(NOW),
            state,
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
            claim_id: "old".into(),
        })
    }

    fn claim() -> Event {
        Event::Claim {
            until: seconds(NOW + 30),
            claim_id: "new".into(),
        }
    }

    fn postpone() -> Event {
        Event::Postpone {
            until: seconds(NOW + 5),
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

    /// The whole table: each state against each event, in the order claim,
    /// postpone, accept, fail, reject, cancel.
    #[test]
    fn every_event_has_an_answer_in_every_state() {
        let now = seconds(NOW);
        let at = seconds(NOW - 1);
        let retry = State::Scheduled {
            due_at: seconds(NOW + 2),
        };
        let postponed = State::Scheduled {
            due_at: seconds(NOW + 5),
        };
        let still_unknown = State::Delivering {
            claimed_until: seconds(NOW + 5),
            claim_id: "old".into(),
        };
        let claimed = State::Delivering {
            claimed_until: seconds(NOW + 30),
            claim_id: "new".into(),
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
                    Ok(postponed),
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
                    Ok(still_unknown),
                    Ok(delivered),
                    Ok(retry),
                    Ok(failed),
                    Err(DeliveryInProgress),
                ],
            ),
            (
                in_state(State::Delivered { at }),
                [const { Err(Finished) }; 6],
            ),
            (in_state(State::Failed { at }), [const { Err(Finished) }; 6]),
            (
                in_state(State::Cancelled { at }),
                [
                    Err(Finished),
                    Err(Finished),
                    Err(Finished),
                    Err(Finished),
                    Err(Finished),
                    Ok(State::Cancelled { at }),
                ],
            ),
        ];
        for (schedule, answers) in table {
            let events = [
                claim(),
                postpone(),
                Event::Accept,
                fail(),
                reject(),
                Event::Cancel,
            ];
            for (event, expected) in events.into_iter().zip(answers) {
                let context = format!("{event:?} in {:?}", schedule.state);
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
    fn postponing_does_not_count_as_an_attempt() {
        let postponed = scheduled(NOW).apply(postpone(), seconds(NOW)).unwrap();
        assert_eq!(postponed.attempts, 1);
    }

    #[test]
    fn postponing_leaves_time_before_the_deadline() {
        let schedule = scheduled(NOW);
        let deadline = schedule.deadline().as_seconds();
        let postponed_at = |now: i64| {
            let until = seconds(now + 300);
            let postponed = schedule.apply(Event::Postpone { until }, seconds(now));
            postponed.unwrap().due_at().unwrap().as_seconds()
        };
        assert_eq!(postponed_at(NOW), NOW + 300);
        assert_eq!(postponed_at(deadline - 100), deadline - 10);
        assert_eq!(postponed_at(deadline - 5), deadline - 4);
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
        let retried = delivering(NOW).apply(fail(), seconds(NOW)).unwrap();
        assert_eq!(retried.last_error.as_deref(), Some("status 503"));
        let claimed = retried.apply(claim(), seconds(NOW + 2)).unwrap();
        let accepted = claimed.apply(Event::Accept, seconds(NOW + 3)).unwrap();
        assert_eq!(accepted.last_error, None);
    }

    #[test]
    fn a_failure_is_final_when_no_attempts_are_left() {
        let mut schedule = delivering(NOW + 30);
        schedule.attempts = schedule.request.retry.max_attempts();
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
        schedule.attempts = schedule.request.retry.max_attempts();
        let failed = schedule.apply(claim(), seconds(NOW)).unwrap();
        assert_eq!(failed.state, State::Failed { at: seconds(NOW) });
        assert_eq!(failed.attempts, schedule.attempts);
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
        assert_eq!(scheduled(5).due_at(), Some(seconds(5)));
        assert_eq!(delivering(6).due_at(), Some(seconds(6)));
        assert_eq!(delivering(6).finished_at(), None);
        let done = in_state(State::Delivered { at: seconds(7) });
        assert_eq!(done.due_at(), None);
        assert_eq!(done.finished_at(), Some(seconds(7)));
    }
}
