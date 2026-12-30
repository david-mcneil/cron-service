use std::collections::BTreeSet;
use std::ops::RangeInclusive;

use chrono::{DateTime, Datelike, Days, Months, NaiveDate, NaiveTime, TimeDelta, Timelike};

use super::Timestamp;

const MONTHS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
/// Their numbers start at 1 for Sunday, as in EventBridge. Unix cron starts at
/// 0.
const WEEKDAYS: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

/// The six fields `minutes hours day-of-month month day-of-week year`, in UTC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cron {
    minutes: BTreeSet<u32>,
    hours: BTreeSet<u32>,
    days: DaySet,
    months: BTreeSet<u32>,
    years: BTreeSet<u32>,
}

/// One of the two fields for days has to be `?`, so only the other one counts.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DaySet {
    OfMonth(BTreeSet<u32>),
    OfWeek(BTreeSet<u32>),
}

impl Cron {
    /// The error says what is wrong, for the person who wrote the expression.
    pub fn parse(fields: &str) -> Result<Self, String> {
        let fields: Vec<_> = fields.split_ascii_whitespace().collect();
        let [minutes, hours, day_of_month, month, day_of_week, year] = fields[..] else {
            return Err(
                "cron needs six fields: minutes hours day-of-month month day-of-week year"
                    .to_owned(),
            );
        };
        let days = match (day_of_month, day_of_week) {
            ("?", "?") => None,
            (days, "?") => Some(DaySet::OfMonth(parse_field(
                "day-of-month",
                days,
                1..=31,
                &[],
            )?)),
            ("?", days) => Some(DaySet::OfWeek(parse_field(
                "day-of-week",
                days,
                1..=7,
                &WEEKDAYS,
            )?)),
            _ => None,
        };
        Ok(Self {
            minutes: parse_field("minutes", minutes, 0..=59, &[])?,
            hours: parse_field("hours", hours, 0..=23, &[])?,
            days: days.ok_or("exactly one of day-of-month and day-of-week must be ?")?,
            months: parse_field("month", month, 1..=12, &MONTHS)?,
            years: parse_field("year", year, 1970..=2199, &[])?,
        })
    }

    /// The first matching minute after `after`, or `None` if there is none.
    pub fn next_after(&self, after: Timestamp) -> Option<Timestamp> {
        let after = DateTime::from_timestamp_millis(after.as_millis())?.naive_utc();
        let next_minute = after.with_second(0)?.with_nanosecond(0)? + TimeDelta::minutes(1);
        let (mut date, mut from) = (next_minute.date(), next_minute.time());
        // Ends because the number of years is limited.
        loop {
            let year = u32::try_from(date.year()).ok()?;
            let next_date = if !self.years.contains(&year) {
                let year = self.years.range(year..).next()?;
                NaiveDate::from_ymd_opt(i32::try_from(*year).ok()?, 1, 1)?
            } else if !self.months.contains(&date.month()) {
                date.with_day(1)?.checked_add_months(Months::new(1))?
            } else {
                if self.days.contains(date)
                    && let Some(time) = self.time_from(from)
                {
                    let time = date.and_time(time).and_utc();
                    return Some(Timestamp::from_millis(time.timestamp_millis()));
                }
                date.checked_add_days(Days::new(1))?
            };
            (date, from) = (next_date, NaiveTime::MIN);
        }
    }

    /// The first matching time of a day that is not before `from`.
    fn time_from(&self, from: NaiveTime) -> Option<NaiveTime> {
        self.hours.range(from.hour()..).find_map(|hour| {
            let first_minute = if *hour == from.hour() {
                from.minute()
            } else {
                0
            };
            let minute = self.minutes.range(first_minute..).next()?;
            NaiveTime::from_hms_opt(*hour, *minute, 0)
        })
    }
}

impl DaySet {
    fn contains(&self, date: NaiveDate) -> bool {
        match self {
            Self::OfMonth(days) => days.contains(&date.day()),
            Self::OfWeek(days) => days.contains(&date.weekday().number_from_sunday()),
        }
    }
}

/// Reads a list such as `1,5-10,*/15`. A name stands for its place in `names`,
/// counted from the lowest number.
fn parse_field(
    field: &str,
    text: &str,
    allowed: RangeInclusive<u32>,
    names: &[&str],
) -> Result<BTreeSet<u32>, String> {
    let (lowest, highest) = (*allowed.start(), *allowed.end());
    let number = |text: &str| {
        let named = names
            .iter()
            .position(|name| name.eq_ignore_ascii_case(text));
        let number = match named {
            Some(position) => lowest + position as u32,
            None => parse_number(text)?,
        };
        allowed.contains(&number).then_some(number)
    };
    let part = |text: &str| -> Option<(RangeInclusive<u32>, u32)> {
        let (range, step) = match text.split_once('/') {
            Some((range, step)) => (range, Some(parse_number(step).filter(|step| *step > 0)?)),
            None => (text, None),
        };
        let range = if range == "*" {
            lowest..=highest
        } else if let Some((first, last)) = range.split_once('-') {
            number(first)?..=number(last)?
        } else {
            let first = number(range)?;
            // With a step, a single number is where the steps start.
            first..=if step.is_some() { highest } else { first }
        };
        (!range.is_empty()).then_some((range, step.unwrap_or(1)))
    };
    let mut values = BTreeSet::new();
    for text in text.split(',') {
        let (range, step) = part(text).ok_or_else(|| {
            format!(
                "{text:?} is not supported in the cron field {field}, which takes numbers from \
                 {lowest} to {highest}, lists, ranges, steps and *"
            )
        })?;
        values.extend(range.step_by(step as usize));
    }
    Ok(values)
}

/// Unlike the parser of the standard library, this takes no sign.
fn parse_number(text: &str) -> Option<u32> {
    let is_number = text.bytes().all(|byte| byte.is_ascii_digit());
    is_number.then(|| text.parse().ok()).flatten()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn at(text: &str) -> Timestamp {
        Timestamp::parse_utc(text).unwrap()
    }

    /// The next times after a Tuesday, at half past ten.
    fn next_three(fields: &str) -> Vec<String> {
        let cron = Cron::parse(fields).unwrap();
        let start = at("2027-01-05T10:30:00");
        std::iter::successors(cron.next_after(start), |time| cron.next_after(*time))
            .take(3)
            .map(|time| time.format_utc())
            .collect()
    }

    #[test]
    fn finds_the_next_times() {
        for (fields, expected) in [
            (
                "* * * * ? *",
                [
                    "2027-01-05T10:31:00",
                    "2027-01-05T10:32:00",
                    "2027-01-05T10:33:00",
                ],
            ),
            (
                "0/15 * * * ? *",
                [
                    "2027-01-05T10:45:00",
                    "2027-01-05T11:00:00",
                    "2027-01-05T11:15:00",
                ],
            ),
            (
                "15 10,22 ? * MON-FRI *",
                [
                    "2027-01-05T22:15:00",
                    "2027-01-06T10:15:00",
                    "2027-01-06T22:15:00",
                ],
            ),
            (
                "0 9 ? * 2 *",
                [
                    "2027-01-11T09:00:00",
                    "2027-01-18T09:00:00",
                    "2027-01-25T09:00:00",
                ],
            ),
            (
                "0 0 31 * ? *",
                [
                    "2027-01-31T00:00:00",
                    "2027-03-31T00:00:00",
                    "2027-05-31T00:00:00",
                ],
            ),
            (
                "0 0 29 feb ? *",
                [
                    "2028-02-29T00:00:00",
                    "2032-02-29T00:00:00",
                    "2036-02-29T00:00:00",
                ],
            ),
            (
                "30 10 5 1 ? 2027-2199/2",
                [
                    "2029-01-05T10:30:00",
                    "2031-01-05T10:30:00",
                    "2033-01-05T10:30:00",
                ],
            ),
        ] {
            assert_eq!(next_three(fields), expected, "{fields}");
        }
    }

    #[test]
    fn an_expression_can_have_no_next_time() {
        for fields in ["0 0 1 1 ? 2026", "0 0 30 2 ? *", "30 10 5 1 ? 2027"] {
            assert_eq!(next_three(fields), [""; 0], "{fields}");
        }
    }

    #[test]
    fn mistakes_and_unsupported_parts_are_errors() {
        for fields in [
            "",
            "0 12 * * ?",
            "0 12 * * ? * *",
            "0 12 * * * *",
            "0 12 ? * ? *",
            "60 12 * * ? *",
            "0 24 * * ? *",
            "0 12 0 * ? *",
            "0 12 ? * 0 *",
            "0 12 ? * 8 *",
            "0 12 L * ? *",
            "0 12 ? * 2#1 *",
            "0 12 15W * ? *",
            "0 12 * FOO ? *",
            "0 12 * * ? 1969",
            "*/0 * * * ? *",
            "10-5 * * * ? *",
            "+5 * * * ? *",
            "1,,2 * * * ? *",
            "/5 * * * ? *",
            "1-2-3 * * * ? *",
            "99999999999 * * * ? *",
        ] {
            assert!(Cron::parse(fields).is_err(), "{fields}");
        }
    }

    proptest! {
        /// Compares with trying every minute.
        #[test]
        fn agrees_with_a_search_minute_by_minute(
            minute in 0u32..60,
            minute_step in 1u32..60,
            hour in 0u32..24,
            weekday in 1u32..8,
            start in 0i64..3_000_000_000,
        ) {
            let cron = Cron::parse(&format!("{minute}/{minute_step} {hour} ? * {weekday} *"));
            let start = Timestamp::from_millis(start * 1000 + 1);
            let found = cron.unwrap().next_after(start).unwrap();
            let matches = |time: i64| {
                let time = DateTime::from_timestamp(time * 60, 0).unwrap();
                time.minute() >= minute
                    && (time.minute() - minute).is_multiple_of(minute_step)
                    && time.hour() == hour
                    && time.weekday().number_from_sunday() == weekday
            };
            let first = start.as_seconds().div_euclid(60) + 1;
            let expected = (first..first + 8 * 24 * 60).find(|time| matches(*time)).unwrap();
            prop_assert_eq!(found, Timestamp::from_millis(expected * 60_000));
        }
    }
}
