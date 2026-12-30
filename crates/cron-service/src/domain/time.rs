use std::fmt;
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, SecondsFormat, Timelike};
use serde::{Deserialize, Serialize};

use super::Zone;

/// A moment, in milliseconds since the Unix epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Timestamp(i64);

const LOCAL_FORMAT: &str = "%Y-%m-%dT%H:%M:%S";

impl Timestamp {
    pub const fn from_millis(millis: i64) -> Self {
        Self(millis)
    }

    pub const fn as_millis(self) -> i64 {
        self.0
    }

    pub const fn as_seconds(self) -> i64 {
        self.0.div_euclid(1000)
    }

    pub fn plus(self, duration: Duration) -> Self {
        Self(self.0.saturating_add(to_millis(duration)))
    }

    pub fn minus(self, duration: Duration) -> Self {
        Self(self.0.saturating_sub(to_millis(duration)))
    }

    /// The time from `earlier` to `self`, or zero if `earlier` is later.
    pub fn since(self, earlier: Self) -> Duration {
        let millis = self.0.saturating_sub(earlier.0);
        Duration::from_millis(u64::try_from(millis).unwrap_or(0))
    }

    /// Reads a time such as `2027-01-05T13:00:00`, which is a moment only
    /// together with a time zone.
    pub fn parse_local(text: &str) -> Option<NaiveDateTime> {
        let time = NaiveDateTime::parse_from_str(text, LOCAL_FORMAT).ok()?;
        // The parser also accepts spaces and missing zeros, and a 60th second,
        // which it returns as more than a second's worth of nanoseconds.
        let is_exact = time.nanosecond() == 0 && time.format(LOCAL_FORMAT).to_string() == text;
        is_exact.then_some(time)
    }

    /// Reads such a time in UTC.
    pub fn parse_utc(text: &str) -> Option<Self> {
        Zone::UTC.latest(Self::parse_local(text)?)
    }

    /// What clocks in `zone` show, in the form that [`Timestamp::parse_local`]
    /// reads. Drops the milliseconds.
    pub fn format_local(self, zone: Zone) -> String {
        zone.local(self)
            .map(|time| time.format(LOCAL_FORMAT).to_string())
            .unwrap_or_default()
    }

    pub fn format_utc(self) -> String {
        self.format_local(Zone::UTC)
    }
}

fn to_millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match DateTime::from_timestamp_millis(self.0) {
            Some(time) => f.write_str(&time.to_rfc3339_opts(SecondsFormat::Millis, true)),
            None => write!(f, "{} ms", self.0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_formats_utc() {
        let time = Timestamp::parse_utc("2027-01-05T13:00:00").unwrap();
        assert_eq!(time.as_millis(), 1_799_154_000_000);
        assert_eq!(time.format_utc(), "2027-01-05T13:00:00");
        assert_eq!(time.to_string(), "2027-01-05T13:00:00.000Z");
    }

    #[test]
    fn rejects_other_formats() {
        for text in [
            "",
            "2027-01-05",
            "2027-01-05T13:00",
            "2027-01-05T13:00:00Z",
            "2027-02-30T13:00:00",
            "2027-01-05T25:00:00",
            "2027-1-5T13:0:0",
            " 2027-01-05T13:00:00",
            "2027-01-05T23:59:60",
        ] {
            assert_eq!(Timestamp::parse_utc(text), None, "{text}");
        }
    }

    #[test]
    fn since_is_never_negative() {
        let (early, late) = (Timestamp::from_millis(100), Timestamp::from_millis(250));
        assert_eq!(late.since(early), Duration::from_millis(150));
        assert_eq!(early.since(late), Duration::ZERO);
    }
}
