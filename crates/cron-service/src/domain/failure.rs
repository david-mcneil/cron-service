//! What went wrong with a schedule, and from when its tenant should hear of it.
//!
//! A one-time event that fails is news once. A recurring schedule can fail every
//! minute for weeks, and nobody wants to hear of each run. It is news when it begins
//! to fail, and again about once a day for as long as it goes on.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::Timestamp;

/// How long a recurring schedule that keeps failing is not news again. It is less
/// than a day, so that a nightly run that takes longer on some days is news every time.
const NEWS_AGAIN_AFTER: Duration = Duration::from_secs(20 * 60 * 60);

/// The latest failure of a schedule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    /// The time of the run that failed, or of the latest one that was missed.
    pub time: Timestamp,
    /// How many attempts that run had. 0 if its event was never sent.
    pub attempts: u32,
    /// `None` if runs were missed after one that went well.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Runs whose time came and that never had an attempt, for example because no
    /// server was running. Only for a recurring schedule.
    pub missed_runs: u32,
    /// From when the tenant should hear of it. The list of failures is in this order.
    pub listed_at: Timestamp,
    /// Whether a run has gone well since, or the caller has changed the schedule. The
    /// next failure is news then.
    pub is_over: bool,
}

impl Failure {
    /// This failure, for a schedule whose latest one was `before`.
    pub fn following(self, before: Option<&Self>) -> Self {
        match before {
            Some(before)
                if !before.is_over && self.listed_at < before.listed_at.plus(NEWS_AGAIN_AFTER) =>
            {
                Self {
                    missed_runs: before.missed_runs.saturating_add(self.missed_runs),
                    listed_at: before.listed_at,
                    ..self
                }
            }
            _ => self,
        }
    }

    /// The same failure, once it is over.
    pub fn over(&self) -> Self {
        Self {
            is_over: true,
            ..self.clone()
        }
    }

    /// Whether the event was never sent. Its target has nothing to do with it then.
    pub fn is_missed(&self) -> bool {
        self.attempts == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::seconds;

    const HOUR: i64 = 60 * 60;

    fn failure(at: i64) -> Failure {
        Failure {
            time: seconds(at),
            attempts: 1,
            error: Some("status 503".to_owned()),
            missed_runs: 0,
            listed_at: seconds(at),
            is_over: false,
        }
    }

    #[test]
    fn a_schedule_that_keeps_failing_is_news_about_once_a_day() {
        let mut news = Vec::new();
        let mut latest: Option<Failure> = None;
        for hour in 0..72 {
            let next = failure(hour * HOUR).following(latest.as_ref());
            assert_eq!(next.time, seconds(hour * HOUR));
            if next.listed_at == next.time {
                news.push(hour);
            }
            latest = Some(next);
        }
        assert_eq!(news, [0, 20, 40, 60]);
    }

    /// Retries can take up to an hour, so a nightly run does not end at the same time
    /// every night.
    #[test]
    fn a_nightly_run_that_fails_is_news_every_night() {
        let first = failure(2 * HOUR);
        let next = failure(25 * HOUR).following(Some(&first));
        assert_eq!(next.listed_at, seconds(25 * HOUR));
    }

    #[test]
    fn a_failure_after_a_run_that_went_well_is_news() {
        let next = failure(60).following(Some(&failure(0).over()));
        assert_eq!(next, failure(60));
    }

    #[test]
    fn missed_runs_add_up_until_the_next_news() {
        let missed = |at, missed_runs| Failure {
            missed_runs,
            ..failure(at)
        };
        let second = missed(60, 3).following(Some(&missed(0, 2)));
        assert_eq!((second.missed_runs, second.listed_at), (5, seconds(0)));
        let later = missed(20 * HOUR, 1).following(Some(&second));
        assert_eq!(later.missed_runs, 1);
    }
}
