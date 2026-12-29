use std::time::Duration;

use serde::{Deserialize, Serialize};

const FIRST_RETRY: Duration = Duration::from_secs(1);
const LONGEST_RETRY: Duration = Duration::from_secs(5 * 60);

const SHORTEST_POSTPONEMENT: Duration = Duration::from_secs(5);
const LONGEST_POSTPONEMENT: Duration = Duration::from_secs(5 * 60);

/// When to give up on an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    /// How many attempts may follow the first one.
    pub max_retries: u32,
    /// How long after its fire time an attempt may still start.
    pub max_age_seconds: u32,
}

impl RetryPolicy {
    pub fn max_attempts(&self) -> u32 {
        self.max_retries.saturating_add(1)
    }

    pub fn max_age(&self) -> Duration {
        Duration::from_secs(self.max_age_seconds.into())
    }
}

/// How long to wait after the given attempt failed. The wait doubles with each
/// attempt, up to a limit. `fraction`, from 0 to 1, varies it between half and
/// all of that, so events that failed together are not retried together.
pub fn retry_delay(attempt: u32, fraction: f64) -> Duration {
    let doublings = attempt.saturating_sub(1).min(16);
    let longest = (FIRST_RETRY * 2u32.pow(doublings)).min(LONGEST_RETRY);
    spread(longest, fraction)
}

/// How long to put off an event because its tenant has no capacity left.
///
/// Putting an event off costs a write. The delay grows with how late the event
/// already is, so a tenant with a large backlog causes fewer writes as the
/// backlog gets older, instead of rewriting all of it every few seconds.
pub fn postpone_delay(lateness: Duration, fraction: f64) -> Duration {
    let longest = lateness.clamp(SHORTEST_POSTPONEMENT, LONGEST_POSTPONEMENT);
    spread(longest, fraction)
}

fn spread(longest: Duration, fraction: f64) -> Duration {
    longest.mul_f64(0.5 + 0.5 * fraction.clamp(0.0, 1.0))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn delays_double_up_to_the_limit() {
        let longest = |attempt| retry_delay(attempt, 1.0).as_secs();
        assert_eq!([1, 2, 3, 4].map(longest), [1, 2, 4, 8]);
        assert_eq!([9, 10, 100, u32::MAX].map(longest), [256, 300, 300, 300]);
    }

    #[test]
    fn older_events_are_postponed_for_longer() {
        let longest = |seconds| postpone_delay(Duration::from_secs(seconds), 1.0).as_secs();
        assert_eq!([0, 5, 60, 100_000].map(longest), [5, 5, 60, 300]);
    }

    proptest! {
        #[test]
        fn delays_stay_between_half_and_all_of_the_longest(
            attempt in 1u32..200,
            fraction in 0.0f64..1.0,
        ) {
            let longest = retry_delay(attempt, 1.0);
            let delay = retry_delay(attempt, fraction);
            prop_assert!(delay >= longest / 2 && delay <= longest);
        }
    }
}
