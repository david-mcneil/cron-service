use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::{Position, Url};

use super::{ClaimId, EventId, Name, RetryPolicy, Timestamp, Window};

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

impl Target {
    /// The host that is called, with the port if it is not the usual one.
    pub fn host(&self) -> &str {
        &self.url[Position::BeforeHost..Position::AfterPort]
    }
}

/// One event to deliver. Only `progress` changes after the schedule has been
/// created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schedule {
    pub tenant: Name,
    pub name: Name,
    pub request: Request,
    /// Identifies the create call, so that a repeat of it is recognised.
    pub client_token: Option<String>,
    /// Sent with every attempt, so that the receiver can recognise repeats.
    pub event_id: EventId,
    pub created_at: Timestamp,
    /// The moment picked within the window. It does not change on a retry.
    pub fire_at: Timestamp,
    pub progress: Progress,
}

/// How far the delivery of an event has got.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Progress {
    /// How many attempts have started.
    pub attempts: u32,
    pub last_error: Option<String>,
    pub state: State,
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

            (State::Delivering { .. }, Event::Accept) => Ok(Progress {
                last_error: None,
                ..progress.with_state(State::Delivered { at: now })
            }),
            (State::Delivering { .. }, Event::Fail { error, retry_at }) => {
                let can_retry = progress.attempts < self.request.retry.max_attempts()
                    && retry_at <= self.deadline();
                let state = if can_retry {
                    State::Scheduled { due_at: retry_at }
                } else {
                    State::Failed { at: now }
                };
                Ok(progress.with_error(error, state))
            }
            (State::Delivering { .. }, Event::Reject { error }) => {
                Ok(progress.with_error(error, State::Failed { at: now }))
            }
            (
                State::Scheduled { .. },
                Event::Accept | Event::Fail { .. } | Event::Reject { .. },
            ) => Err(Refusal::NotDelivering),

            (State::Scheduled { .. }, Event::Cancel) => {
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

    /// The last moment at which an attempt may start. The age of an event that
    /// was created after its fire time counts from its creation, or it could be
    /// too old as soon as it is accepted.
    pub fn deadline(&self) -> Timestamp {
        let start = self.fire_at.max(self.created_at);
        start.plus(self.request.retry.max_age())
    }

    fn start_attempt(&self, until: Timestamp, claim_id: ClaimId, now: Timestamp) -> Progress {
        let progress = &self.progress;
        // Attempts are counted when they start. A delivery that crashes its
        // server every time therefore still runs out of attempts.
        if progress.attempts >= self.request.retry.max_attempts() {
            return progress.with_error(
                "the last attempt ended without a known outcome".to_owned(),
                State::Failed { at: now },
            );
        }
        if now > self.deadline() {
            let error = match progress.state {
                State::Delivering { .. } => {
                    "the last attempt ended without a known outcome, and it is too late for another"
                }
                _ => "the event expired before it could be delivered",
            };
            return progress.with_error(error.to_owned(), State::Failed { at: now });
        }
        Progress {
            attempts: progress.attempts + 1,
            ..progress.with_state(State::Delivering {
                claimed_until: until,
                claim_id,
            })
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
        }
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
    use std::time::Duration;

    use super::*;
    use crate::test_support::{seconds, test_schedule};

    const NOW: i64 = 1000;

    fn in_state(state: State) -> Schedule {
        Schedule {
            fire_at: seconds(NOW),
            progress: Progress {
                attempts: 1,
                last_error: None,
                state,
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

    /// The whole table: each state against each event, in the order claim,
    /// accept, fail, reject, cancel.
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
}
