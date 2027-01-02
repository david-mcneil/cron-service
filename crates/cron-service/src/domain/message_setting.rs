//! Where a tenant wants to be told of its failures, and when to look for some.
//!
//! Nobody keeps a list of the messages that have to be sent. The failures are in the
//! schedules, and the setting says up to when the tenant has been told of them. A check
//! reads the failures since then and sends one message about all of them.
//!
//! A server that is about to store a failure first makes sure that a check follows. If
//! it crashes between the two, the check finds nothing, which does no harm. The other
//! way around, the failure would be stored and nobody would look for it.
//!
//! A failure is stored a moment after it happened, and is in the index a little later
//! still. A check therefore leaves out the last minute. It looks at that minute the next
//! time, so each failure needs a check that comes at least a minute after it.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use url::Url;

use super::failure::Failure;
use super::{Name, Timestamp};

/// How long a failure may take to be in the index. Checks leave out the failures of
/// this time.
const SETTLING_TIME: Duration = Duration::from_secs(60);

/// How long after a failure its check comes at the earliest. What is more than the
/// [`SETTLING_TIME`] covers later failures as well, so that not each one has to change
/// the setting.
const CHECK_AFTER: Duration = Duration::from_secs(90);

/// Spreads the checks of tenants whose events fail at the same moment.
const SPREAD: Duration = Duration::from_secs(90);

/// How long a server remembers that a tenant wants no messages. The first check after a
/// tenant has given a URL covers the failures of this time as well.
pub const REMEMBERED_ABSENCE: Duration = Duration::from_secs(60);

/// The time from one message to the next, unless the URL did not accept it.
const MESSAGE_INTERVAL: Duration = Duration::from_secs(5 * 60);

/// How long to wait after the first message that was not accepted. Each further one
/// doubles this, up to the longest.
const FIRST_WAIT: Duration = Duration::from_secs(60);
const LONGEST_WAIT: Duration = Duration::from_secs(60 * 60);

/// Where the failure messages of a tenant go, and how far they have come. A tenant has
/// one of these or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageSetting {
    pub url: Url,
    /// When the tenant first gave a URL. Nothing that failed before is told.
    pub created_at: Timestamp,
    pub progress: MessageProgress,
}

/// What servers have done and have to do for the messages of a tenant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MessageProgress {
    /// The tenant needs no message about what failed up to this moment.
    pub told_until: Timestamp,
    /// When the next check is. `None` as long as nothing has failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub due_at: Option<Timestamp>,
    /// A check before this moment is not enough, and another one has to follow.
    pub needed_at: Timestamp,
    /// How many messages in a row were not accepted.
    pub refusals: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_accepted_at: Option<Timestamp>,
    /// Why the latest message was not accepted. `None` if it was.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// What a check found and what came of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckOutcome {
    /// Nothing had failed.
    NothingToTell,
    Accepted,
    NotAccepted {
        error: String,
    },
}

impl MessageSetting {
    /// The setting of a tenant that has asked for messages at `now`.
    pub fn new(url: Url, now: Timestamp) -> Self {
        let first_check = first_check_after(now);
        Self {
            url,
            created_at: now,
            progress: MessageProgress {
                told_until: now,
                due_at: Some(first_check),
                needed_at: first_check,
                refusals: 0,
                last_accepted_at: None,
                last_error: None,
            },
        }
    }

    /// The same setting with another URL. What the old one did not accept goes to the
    /// new one.
    pub fn with_url(&self, url: Url, now: Timestamp) -> Self {
        let first_check = first_check_after(now);
        Self {
            url,
            created_at: self.created_at,
            progress: MessageProgress {
                due_at: Some(first_check),
                needed_at: first_check,
                refusals: 0,
                last_error: None,
                ..self.progress.clone()
            },
        }
    }

    /// Up to when failures can happen without another change of this setting, because a
    /// check follows that is late enough to find them.
    pub fn covers_until(&self) -> Option<Timestamp> {
        let needed_at = self.progress.needed_at;
        self.progress.due_at.map(|_| needed_at.minus(SETTLING_TIME))
    }

    /// The setting that a failure at `now` needs, or `None` if it can stay as it is.
    /// `fraction`, from 0 to 1, chooses a moment within the time for the check.
    pub fn expecting_failure(&self, now: Timestamp, fraction: f64) -> Option<Self> {
        if self.covers_until().is_some_and(|until| now <= until) {
            return None;
        }
        let needed_at = now.plus(CHECK_AFTER);
        let due_at = self.progress.due_at.unwrap_or_else(|| {
            let spread = needed_at.plus(SPREAD.mul_f64(fraction));
            spread.max(self.next_message_at())
        });
        Some(self.with_progress(MessageProgress {
            due_at: Some(due_at),
            needed_at,
            ..self.progress.clone()
        }))
    }

    /// The earliest moment for another message, so that there are not too many.
    fn next_message_at(&self) -> Timestamp {
        let last = self.progress.last_accepted_at;
        last.map_or(self.created_at, |last| last.plus(MESSAGE_INTERVAL))
    }

    /// The setting while one server makes the check that is due, or `None` if none is.
    /// If that server disappears, the check is due again after `length`.
    pub fn claimed(&self, now: Timestamp, length: Duration) -> Option<Self> {
        let is_due = self.progress.due_at.is_some_and(|due_at| due_at <= now);
        is_due.then(|| {
            self.with_progress(MessageProgress {
                due_at: Some(now.plus(length)),
                ..self.progress.clone()
            })
        })
    }

    /// The latest failures that a check at `checked_at` can tell of. It may not have
    /// found later ones.
    pub fn tells_until(checked_at: Timestamp) -> Timestamp {
        checked_at.minus(SETTLING_TIME)
    }

    /// The setting after a check that started at `checked_at`. It may have changed since,
    /// so this can be done again with what it has become.
    pub fn after_check(
        &self,
        checked_at: Timestamp,
        outcome: &CheckOutcome,
        now: Timestamp,
    ) -> Self {
        let mut progress = self.progress.clone();
        if let CheckOutcome::NotAccepted { error } = outcome {
            let doublings = progress.refusals.min(16);
            let wait = FIRST_WAIT.saturating_mul(1 << doublings).min(LONGEST_WAIT);
            progress.refusals = progress.refusals.saturating_add(1);
            progress.last_error = Some(error.clone());
            progress.due_at = Some(now.plus(wait));
            return self.with_progress(progress);
        }
        progress.told_until = progress.told_until.max(Self::tells_until(checked_at));
        progress.refusals = 0;
        if *outcome == CheckOutcome::Accepted {
            progress.last_accepted_at = Some(now);
            progress.last_error = None;
        }
        let mut next = self.with_progress(progress);
        // Something may have failed too late for this check.
        let is_needed = next.progress.needed_at > checked_at;
        next.progress.due_at =
            is_needed.then(|| next.progress.needed_at.max(next.next_message_at()));
        next
    }

    fn with_progress(&self, progress: MessageProgress) -> Self {
        Self {
            url: self.url.clone(),
            created_at: self.created_at,
            progress,
        }
    }
}

/// When the first check is after a tenant has given a URL.
fn first_check_after(now: Timestamp) -> Timestamp {
    now.plus(REMEMBERED_ABSENCE).plus(CHECK_AFTER)
}

/// What one message tells a tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailureReport {
    /// Schedules with their latest failure, the latest first.
    pub failures: Vec<(Name, Failure)>,
    /// Whether there are others. The tenant finds them in the list of failures.
    pub has_more: bool,
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::test_support::seconds;

    fn url(path: &str) -> Url {
        format!("https://shop.example/{path}").parse().unwrap()
    }

    /// A setting after its first check, which has found nothing.
    fn quiet() -> MessageSetting {
        let setting = MessageSetting::new(url("a"), seconds(0));
        let quiet = setting.after_check(seconds(150), &CheckOutcome::NothingToTell, seconds(150));
        assert_eq!(quiet.progress.due_at, None);
        quiet
    }

    fn not_accepted() -> CheckOutcome {
        CheckOutcome::NotAccepted {
            error: "status 503".to_owned(),
        }
    }

    #[test]
    fn a_check_comes_a_few_minutes_after_the_first_failure() {
        for (fraction, due_at) in [(0.0, 1090), (1.0, 1180)] {
            let setting = quiet().expecting_failure(seconds(1000), fraction).unwrap();
            assert_eq!(setting.progress.due_at, Some(seconds(due_at)));
            // The next ones need no change for a while, and then no other check.
            assert_eq!(setting.expecting_failure(seconds(1030), 0.5), None);
            let later = setting.expecting_failure(seconds(1031), 0.5).unwrap();
            assert_eq!(later.progress.due_at, Some(seconds(due_at)));
            assert_eq!(later.progress.needed_at, seconds(1121));
        }
    }

    #[test]
    fn messages_are_at_least_five_minutes_apart() {
        let setting = quiet().expecting_failure(seconds(1000), 0.0).unwrap();
        let busy = setting.expecting_failure(seconds(1080), 0.0).unwrap();
        let told = setting.after_check(seconds(1090), &CheckOutcome::Accepted, seconds(1092));
        assert_eq!(told.progress.due_at, None);
        assert_eq!(told.progress.told_until, seconds(1030));
        let next = told.expecting_failure(seconds(1100), 0.0).unwrap();
        assert_eq!(next.progress.due_at, Some(seconds(1392)));
        // A failure that came too late for the check has the next one planned.
        let told = busy.after_check(seconds(1090), &CheckOutcome::Accepted, seconds(1092));
        assert_eq!(told.progress.due_at, Some(seconds(1392)));
    }

    #[test]
    fn a_message_that_is_not_accepted_is_sent_again_ever_less_often() {
        let mut setting = quiet().expecting_failure(seconds(1000), 0.0).unwrap();
        let told_until = setting.progress.told_until;
        let mut waits = Vec::new();
        for _ in 0..40 {
            let now = setting.progress.due_at.unwrap();
            setting = setting.after_check(now, &not_accepted(), now);
            waits.push(setting.progress.due_at.unwrap().since(now).as_secs() / 60);
        }
        assert_eq!(waits[..8], [1, 2, 4, 8, 16, 32, 60, 60]);
        assert_eq!(waits[39], 60);
        assert_eq!(setting.progress.told_until, told_until);
        assert_eq!(setting.progress.last_error.as_deref(), Some("status 503"));

        let now = setting.progress.due_at.unwrap();
        let told = setting.after_check(now, &CheckOutcome::Accepted, now);
        assert_eq!(told.progress.last_error, None);
        assert_eq!(told.progress.refusals, 0);
    }

    #[test]
    fn another_url_gets_what_the_old_one_did_not_accept() {
        let failing = quiet().after_check(seconds(1000), &not_accepted(), seconds(1000));
        let changed = failing.with_url(url("b"), seconds(1010));
        assert_eq!(changed.created_at, seconds(0));
        let expected = MessageProgress {
            due_at: Some(seconds(1160)),
            needed_at: seconds(1160),
            ..quiet().progress
        };
        assert_eq!(changed.progress, expected);
    }

    #[test]
    fn a_check_is_made_once_it_is_due() {
        let setting = quiet().expecting_failure(seconds(1000), 0.0).unwrap();
        const CLAIM: Duration = Duration::from_secs(30);
        assert_eq!(quiet().claimed(seconds(5000), CLAIM), None);
        assert_eq!(setting.claimed(seconds(1089), CLAIM), None);
        let claimed = setting.claimed(seconds(1090), CLAIM).unwrap();
        assert_eq!(claimed.progress.due_at, Some(seconds(1120)));
        assert_eq!(claimed.claimed(seconds(1119), CLAIM), None);
    }

    /// Something that happens to a setting. Checks can overlap, and a server can
    /// disappear in the middle of one.
    #[derive(Debug, Clone)]
    enum Step {
        Wait(i64),
        Fail,
        StartCheck,
        EndCheck { number: usize, is_accepted: bool },
        SetUrl,
    }

    fn any_step() -> impl Strategy<Value = Step> {
        prop_oneof![
            4 => (1..120_i64).prop_map(Step::Wait),
            3 => Just(Step::Fail),
            3 => Just(Step::StartCheck),
            3 => (0..3_usize, any::<bool>())
                .prop_map(|(number, is_accepted)| Step::EndCheck { number, is_accepted }),
            1 => Just(Step::SetUrl),
        ]
    }

    /// A check finds the failures after `from`, up to `until`.
    struct Check {
        started_at: Timestamp,
        from: Timestamp,
        until: Timestamp,
    }

    impl Check {
        fn finds(&self, failure: Timestamp) -> bool {
            self.from < failure && failure <= self.until
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// Whatever happens, the tenant has been told of a failure, or a check is planned
        /// that comes late enough to find it.
        #[test]
        fn no_failure_is_forgotten(steps in prop::collection::vec(any_step(), 1..60)) {
            let mut setting = MessageSetting::new(url("a"), seconds(0));
            let mut now = seconds(1);
            let (mut untold, mut checks) = (Vec::new(), Vec::<Check>::new());
            for step in steps {
                match step {
                    Step::Wait(time) => now = now.plus(Duration::from_secs(time as u64)),
                    Step::Fail => {
                        // A server may still believe that the tenant wants no messages.
                        if now > setting.created_at.plus(REMEMBERED_ABSENCE) {
                            let changed = setting.expecting_failure(now, 0.5);
                            setting = changed.unwrap_or(setting);
                        }
                        untold.push(now);
                    }
                    Step::StartCheck => if let Some(claimed) = setting.claimed(now, Duration::from_secs(30)) {
                        checks.push(Check {
                            started_at: now,
                            from: setting.progress.told_until,
                            until: MessageSetting::tells_until(now),
                        });
                        setting = claimed;
                    },
                    Step::EndCheck { number, is_accepted } => if number < checks.len() {
                        let check = checks.swap_remove(number);
                        let outcome = if !untold.iter().any(|failure| check.finds(*failure)) {
                            CheckOutcome::NothingToTell
                        } else if is_accepted {
                            untold.retain(|failure| !check.finds(*failure));
                            CheckOutcome::Accepted
                        } else {
                            not_accepted()
                        };
                        setting = setting.after_check(check.started_at, &outcome, now);
                    },
                    Step::SetUrl => setting = setting.with_url(url("b"), now),
                }
                let progress = &setting.progress;
                for failure in &untold {
                    let is_found = progress.told_until < *failure
                        && *failure <= MessageSetting::tells_until(progress.needed_at);
                    prop_assert!(progress.due_at.is_some() && is_found, "{failure}: {progress:?}");
                }
            }
        }
    }
}
