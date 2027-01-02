//! Works out when a recurring schedule runs next.
//!
//! Its rule is either `rate(5 minutes)` or `cron(...)`. This file handles
//! rates, and leaves cron expressions to `cron`. It also handles what is the
//! same for both: the first and last time for a run, and the run delay, which
//! is how long after its time each run fires.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::cron::Cron;
use super::window::MINUTE;
use super::{Timestamp, Window, WindowError, Zone};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);
const MAX_PERIOD: Duration = Duration::from_secs(366 * 24 * 60 * 60);

/// Bounds the size of a stored expression.
const MAX_EXPRESSION: usize = 256;

/// The times at which a schedule runs again and again.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Recurrence {
    pub rule: Rule,
    /// No run is for a time before this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<Timestamp>,
    /// No run is for a time after this.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<Timestamp>,
    pub window_minutes: u32,
}

/// `rate(5 minutes)` or `cron(0 9 ? * MON-FRI *)`. It is stored as it was
/// written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Rule {
    text: String,
    kind: Kind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    Rate(Duration),
    /// In a box, because it is much larger than a rate.
    Cron(Box<Cron>),
}

/// How a schedule begins once its timing is known.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FirstRun {
    pub fire_at: Timestamp,
    /// How long after its time each run fires. Zero for a schedule that runs once.
    pub delay: Duration,
    /// The time that the rule gives. `None` for a schedule that runs once.
    pub time: Option<Timestamp>,
}

impl Rule {
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The first time after `after`. Rates count from `anchor`, which is itself
    /// such a time.
    ///
    /// A rate is the same in every zone: a day in it has 24 hours, even if the
    /// clocks change.
    fn next_after(&self, after: Timestamp, anchor: Timestamp, zone: &Zone) -> Option<Timestamp> {
        match &self.kind {
            Kind::Cron(cron) => cron.next_after(after, zone),
            Kind::Rate(_) if after < anchor => Some(anchor),
            Kind::Rate(period) => {
                let period = i64::try_from(period.as_millis()).ok()?;
                let passed = (after.as_millis() - anchor.as_millis()) / period;
                Some(Timestamp::from_millis(
                    anchor.as_millis() + (passed + 1) * period,
                ))
            }
        }
    }
}

impl TryFrom<String> for Rule {
    type Error = String;

    /// The error says what is wrong, for the person who wrote the expression.
    fn try_from(text: String) -> Result<Self, String> {
        if text.len() > MAX_EXPRESSION {
            return Err(format!(
                "the expression is longer than {MAX_EXPRESSION} bytes"
            ));
        }
        let inside = |prefix| text.strip_prefix(prefix)?.strip_suffix(')');
        let kind = if let Some(rate) = inside("rate(") {
            Kind::Rate(parse_rate(rate).ok_or(
                "a rate must have the form rate(5 minutes), with a positive number of minutes, \
                 hours or days, and at most 366 days",
            )?)
        } else if let Some(fields) = inside("cron(") {
            Kind::Cron(Box::new(Cron::parse(fields)?))
        } else {
            return Err("the expression is none of at(...), rate(...) and cron(...)".to_owned());
        };
        Ok(Self { text, kind })
    }
}

impl From<Rule> for String {
    fn from(rule: Rule) -> Self {
        rule.text
    }
}

fn parse_rate(text: &str) -> Option<Duration> {
    let (number, unit) = text.split_once(' ')?;
    let minutes = match unit {
        "minute" | "minutes" => 1,
        "hour" | "hours" => 60,
        "day" | "days" => 24 * 60,
        _ => return None,
    };
    if !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let period = MINUTE.checked_mul(number.parse::<u32>().ok()?.checked_mul(minutes)?)?;
    (!period.is_zero() && period <= MAX_PERIOD).then_some(period)
}

impl Recurrence {
    /// The first time after `after`, for a schedule that has had this recurrence
    /// since `since` and whose rule is about times in `zone`.
    pub fn next_after(&self, after: Timestamp, since: Timestamp, zone: &Zone) -> Option<Timestamp> {
        let just_before = |time: Timestamp| time.minus(Duration::from_millis(1));
        let after = self
            .start
            .map_or(after, |start| after.max(just_before(start)));
        let next = self
            .rule
            .next_after(after, self.start.unwrap_or(since), zone)?;
        self.end.is_none_or(|end| next <= end).then_some(next)
    }

    /// At most how many runs there are within 24 hours. A rule for some days only
    /// counts as if it was for every day, and one with a start as if it had begun.
    ///
    /// Around a clock change there can be more, by what the rule gives in an hour.
    pub fn runs_per_day(&self) -> usize {
        match &self.rule.kind {
            Kind::Cron(cron) => cron.times_per_day(),
            Kind::Rate(period) => DAY.as_secs().div_ceil(period.as_secs()) as usize,
        }
    }

    /// Whether `other` gives the same times, except that it may end earlier or
    /// later.
    pub fn differs_only_in_end(&self, other: &Self) -> bool {
        let with_same_end = Self {
            end: self.end,
            ..other.clone()
        };
        *self == with_same_end
    }

    /// The first run of a schedule that is created at `now`, given a `fraction`
    /// from 0 to 1.
    ///
    /// The fraction picks a moment in the window, or in the minute if there is none,
    /// and every run fires as long after its time as the first one. The time between
    /// two runs is therefore what the rule says, and schedules with the same rule stay
    /// apart.
    pub fn first_run(
        &self,
        now: Timestamp,
        zone: &Zone,
        fraction: f64,
    ) -> Result<FirstRun, WindowError> {
        if let Some(start) = self.start {
            Window::new(start, Duration::ZERO)?.check_not_too_far(now)?;
        }
        let time = self
            .next_after(now.minus(Duration::from_millis(1)), now, zone)
            .ok_or(WindowError::NeverRuns)?;
        let window = Window::new(time, MINUTE * self.window_minutes)?;
        let fire_at = window.fire_time(now, fraction);
        Ok(FirstRun {
            fire_at,
            delay: fire_at.since(time),
            time: Some(time),
        })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::test_support::seconds;

    fn recurrence(rule: &str) -> Recurrence {
        Recurrence {
            rule: rule.to_owned().try_into().unwrap(),
            start: None,
            end: None,
            window_minutes: 0,
        }
    }

    #[test]
    fn rates_have_a_number_and_a_unit() {
        for (text, minutes) in [
            ("1 minute", 1),
            ("5 minutes", 5),
            ("2 hours", 120),
            ("366 days", 527_040),
        ] {
            assert_eq!(parse_rate(text), Some(MINUTE * minutes), "{text}");
        }
        for text in [
            "",
            "5",
            "0 minutes",
            "-1 minutes",
            "+1 minutes",
            "1.5 hours",
            "30 seconds",
            "367 days",
            "5  minutes",
            "4294967295 days",
        ] {
            assert_eq!(parse_rate(text), None, "{text}");
        }
        assert!(Rule::try_from("every(5 minutes)".to_owned()).is_err());
        assert!(Rule::try_from(format!("rate({} minutes)", "0".repeat(300))).is_err());
    }

    #[test]
    fn a_rate_counts_from_the_creation_or_the_start() {
        let mut every_minute = recurrence("rate(1 minute)");
        let next = |recurrence: &Recurrence, after| {
            let next = recurrence.next_after(seconds(after), seconds(10), &Zone::UTC);
            next.map(|time| time.as_seconds())
        };
        assert_eq!(next(&every_minute, 9), Some(10));
        assert_eq!(next(&every_minute, 10), Some(70));
        assert_eq!(next(&every_minute, 129), Some(130));
        every_minute.start = Some(seconds(100));
        assert_eq!(next(&every_minute, 10), Some(100));
        assert_eq!(next(&every_minute, 100), Some(160));
        every_minute.end = Some(seconds(160));
        assert_eq!(next(&every_minute, 159), Some(160));
        assert_eq!(next(&every_minute, 160), None);
    }

    #[test]
    fn the_runs_of_a_day_follow_from_the_rule() {
        for (rule, runs) in [
            ("rate(1 minute)", 1440),
            ("rate(7 minutes)", 206),
            ("rate(1 day)", 1),
            ("rate(366 days)", 1),
            ("cron(* * * * ? *)", 1440),
            ("cron(0/5 9-17 * * ? *)", 108),
            ("cron(0 9 ? * MON-FRI *)", 1),
            ("cron(0,30 0 1 1 ? 2030)", 2),
        ] {
            assert_eq!(recurrence(rule).runs_per_day(), runs, "{rule}");
        }
    }

    proptest! {
        /// Counts the runs of 24 hours that begin at any moment.
        #[test]
        fn no_day_has_more_runs_than_expected(
            rule in prop_oneof![
                (1u32..3000).prop_map(|minutes| format!("rate({minutes} minutes)")),
                (0u32..60, 1u32..60, 0u32..24, 1u32..24, prop::sample::select(vec!["* * ?", "? * MON", "1 * ?"]))
                    .prop_map(|(minute, minutes, hour, hours, days)| {
                        format!("cron({minute}/{minutes} {hour}/{hours} {days} *)")
                    }),
            ],
            start in 1_798_000_000i64..1_801_000_000,
        ) {
            let recurrence = recurrence(&rule);
            let (start, zone) = (seconds(start), Zone::UTC);
            let next = |time: &Timestamp| recurrence.next_after(*time, seconds(0), &zone);
            let runs = std::iter::successors(next(&start), next);
            let count = runs.take_while(|time| *time <= start.plus(DAY)).count();
            prop_assert!(count <= recurrence.runs_per_day(), "{count}");
            // Nothing is counted that cannot happen, apart from whole days.
            if rule.contains("* * ?") {
                prop_assert_eq!(count, recurrence.runs_per_day());
            }
        }
    }

    #[test]
    fn a_start_limits_cron_expressions_too() {
        let mut hourly = recurrence("cron(0 * * * ? *)");
        hourly.start = Some(seconds(7200));
        assert_eq!(
            hourly.next_after(seconds(5), seconds(0), &Zone::UTC),
            Some(seconds(7200))
        );
        assert_eq!(
            hourly.next_after(seconds(7200), seconds(0), &Zone::UTC),
            Some(seconds(10_800))
        );
    }

    #[test]
    fn only_the_start_has_to_be_within_a_year() {
        let utc = |text| Timestamp::parse_utc(text).unwrap();
        let now = utc("2028-03-01T00:00:00");
        let mut leap_days = recurrence("cron(0 0 29 2 ? *)");
        let first = leap_days.first_run(now, &Zone::UTC, 0.0).unwrap();
        assert_eq!(first.fire_at, utc("2032-02-29T00:00:00"));
        leap_days.start = Some(utc("2030-01-01T00:00:00"));
        let refused = leap_days.first_run(now, &Zone::UTC, 0.0);
        assert_eq!(refused, Err(WindowError::TooFarAhead));
    }

    #[test]
    fn the_first_run_is_picked_from_the_window() {
        let mut hourly = recurrence("cron(0 * * * ? *)");
        let first = |recurrence: &Recurrence| recurrence.first_run(seconds(5), &Zone::UTC, 1.0);
        let run = |delay| FirstRun {
            fire_at: seconds(3600 + delay as i64),
            delay: Duration::from_secs(delay),
            time: Some(seconds(3600)),
        };
        assert_eq!(first(&hourly), Ok(run(30)));
        hourly.window_minutes = 10;
        // The end of a window is kept free, as for a schedule that runs once.
        assert_eq!(first(&hourly), Ok(run(570)));
        hourly.end = Some(seconds(3599));
        assert_eq!(first(&hourly), Err(WindowError::NeverRuns));
        hourly.start = Some(seconds(400 * 24 * 60 * 60));
        hourly.end = None;
        assert_eq!(first(&hourly), Err(WindowError::TooFarAhead));
    }

    #[test]
    fn the_stored_form_is_the_text() {
        let daily = recurrence("cron(0 9 ? * MON-FRI *)");
        let stored = serde_json::to_string(&daily).unwrap();
        assert_eq!(
            stored,
            r#"{"rule":"cron(0 9 ? * MON-FRI *)","window_minutes":0}"#
        );
        assert_eq!(serde_json::from_str::<Recurrence>(&stored).unwrap(), daily);
    }
}
