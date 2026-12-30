use std::collections::BTreeSet;
use std::ops::RangeInclusive;

use chrono::{Datelike, Days, Months, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta, Timelike};

use super::{Timestamp, Zone};

const MONTHS: [&str; 12] = [
    "JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];
/// Their numbers start at 1 for Sunday, as in EventBridge. Unix cron starts at
/// 0.
const WEEKDAYS: [&str; 7] = ["SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"];

/// The six fields `minutes hours day-of-month month day-of-week year`.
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

    /// The first moment after `after` at which clocks in `zone` show a matching
    /// time, or `None` if there is none.
    ///
    /// Times that a clock change skips are left out. Of a time that comes
    /// twice, only the second one counts, as in EventBridge. A rule for every
    /// hour is not about the time of day, though, and it goes on through both.
    pub fn next_after(&self, after: Timestamp, zone: Zone) -> Option<Timestamp> {
        let next = self.next_by(after, zone, Zone::latest);
        if self.hours.len() < 24 {
            return next;
        }
        let next_earliest = self.next_by(after, zone, Zone::earliest);
        next.into_iter().chain(next_earliest).min()
    }

    /// Like `next_after`, with `to_time` to choose between two moments at which
    /// clocks show the same.
    fn next_by(
        &self,
        after: Timestamp,
        zone: Zone,
        to_time: fn(Zone, NaiveDateTime) -> Option<Timestamp>,
    ) -> Option<Timestamp> {
        let local = zone.local(after)?;
        // If clocks will show this again, and that is the one that counts, then
        // the same is true of times just before it.
        let until_again = to_time(zone, local)?.since(after);
        let start = local - TimeDelta::from_std(until_again).ok()?;
        std::iter::successors(self.next_local(start), |local| self.next_local(*local))
            .filter_map(|local| to_time(zone, local))
            .find(|time| *time > after)
    }

    /// The first matching minute after `after`, whatever the zone.
    fn next_local(&self, after: NaiveDateTime) -> Option<NaiveDateTime> {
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
                    return Some(date.and_time(time));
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
    use crate::test_support::zone;

    fn at(text: &str) -> Timestamp {
        Timestamp::parse_utc(text).unwrap()
    }

    /// The next times after a Tuesday, at half past ten.
    fn next_three(fields: &str) -> Vec<String> {
        let cron = Cron::parse(fields).unwrap();
        let start = at("2027-01-05T10:30:00");
        let next = |time| cron.next_after(time, Zone::UTC);
        std::iter::successors(next(start), |time| next(*time))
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

    /// All times of a rule from noon to noon, in UTC, without the date.
    fn in_one_day(fields: &str, zone_name: &str, noon: &str) -> Vec<String> {
        let cron = Cron::parse(fields).unwrap();
        let next = |time| cron.next_after(time, zone(zone_name));
        let noon = at(noon);
        std::iter::successors(next(noon), |time| next(*time))
            .take_while(|time| time.since(noon).as_secs() < 24 * 60 * 60)
            .map(|time| time.format_utc()[11..16].to_owned())
            .collect()
    }

    #[test]
    fn a_time_of_day_stays_the_same_when_the_clocks_change() {
        let nine = |noon| in_one_day("0 9 * * ? *", "Europe/Berlin", noon);
        assert_eq!(nine("2027-03-26T12:00:00"), ["08:00"]);
        assert_eq!(nine("2027-03-27T12:00:00"), ["07:00"]);
        assert_eq!(nine("2027-10-29T12:00:00"), ["07:00"]);
        assert_eq!(nine("2027-10-30T12:00:00"), ["08:00"]);
    }

    /// The example in the user guide of EventBridge Scheduler. Clocks in Los
    /// Angeles go from 2:00 to 3:00, and in autumn from 2:00 to 1:00.
    #[test]
    fn a_skipped_time_is_left_out_and_a_repeated_one_runs_once() {
        let (la, spring, autumn) = (
            "America/Los_Angeles",
            "2027-03-13T12:00:00",
            "2027-11-06T12:00:00",
        );
        assert_eq!(in_one_day("30 2 * * ? *", la, spring), [""; 0]);
        assert_eq!(in_one_day("30 2 * * ? *", la, autumn), ["10:30"]);
        // It comes at 8:30 and 9:30 UTC.
        assert_eq!(in_one_day("30 1 * * ? *", la, autumn), ["09:30"]);
        assert_eq!(
            in_one_day("0/20 1 * * ? *", la, autumn),
            ["09:00", "09:20", "09:40"]
        );
    }

    #[test]
    fn a_rule_for_every_hour_has_no_gap_when_the_clocks_change() {
        for (name, noon) in [
            ("America/Los_Angeles", "2027-03-13T12:00:00"),
            ("America/Los_Angeles", "2027-11-06T12:00:00"),
            // By half an hour.
            ("Australia/Lord_Howe", "2027-04-03T12:00:00"),
        ] {
            let times = in_one_day("0/30 * * * ? *", name, noon);
            assert_eq!(times.len(), 47, "{name} {noon}: {times:?}");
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
            let found = cron.unwrap().next_after(start, Zone::UTC).unwrap();
            let matches = |time: i64| {
                let time = Zone::UTC.local(Timestamp::from_millis(time * 60_000)).unwrap();
                time.minute() >= minute
                    && (time.minute() - minute).is_multiple_of(minute_step)
                    && time.hour() == hour
                    && time.weekday().number_from_sunday() == weekday
            };
            let first = start.as_seconds().div_euclid(60) + 1;
            let expected = (first..first + 8 * 24 * 60).find(|time| matches(*time)).unwrap();
            prop_assert_eq!(found, Timestamp::from_millis(expected * 60_000));
        }

        /// Compares with trying every minute, near changes of the clocks.
        #[test]
        fn agrees_with_a_search_in_every_zone(
            zone_name in prop::sample::select(vec![
                "Europe/Berlin", "America/New_York", "Australia/Lord_Howe", "Asia/Kathmandu",
            ]),
            transition in prop::sample::select(vec![
                "2027-03-28T01:00:00", "2027-10-31T01:00:00", "2027-03-14T07:00:00",
                "2027-11-07T06:00:00", "2027-04-03T15:00:00", "2027-10-02T15:30:00",
            ]),
            offset in -180i64..180,
            minute_step in 1u32..60,
            hours in prop::sample::select(vec!["*", "1", "2", "0-2", "2-23"]),
        ) {
            let zone = zone(zone_name);
            let cron = Cron::parse(&format!("0/{minute_step} {hours} * * ? *")).unwrap();
            let start = at(transition).as_seconds() / 60 + offset;
            let time = |minutes: i64| Timestamp::from_millis(minutes * 60_000);
            let matches = |time: Timestamp| {
                let local = zone.local(time).unwrap();
                cron.minutes.contains(&local.minute())
                    && cron.hours.contains(&local.hour())
                    && (hours == "*" || zone.latest(local) == Some(time))
            };
            let expected = (start + 1..start + 3 * 24 * 60).map(time).find(|t| matches(*t));
            prop_assert_eq!(cron.next_after(time(start), zone), expected);
        }
    }
}
