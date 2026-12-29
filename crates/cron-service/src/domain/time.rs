use std::fmt;
use std::time::Duration;

use chrono::{DateTime, NaiveDateTime, SecondsFormat};
use serde::{Deserialize, Serialize};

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

    /// Reads a UTC time such as `2027-01-05T13:00:00`.
    pub fn parse_utc(text: &str) -> Option<Self> {
        let time = NaiveDateTime::parse_from_str(text, LOCAL_FORMAT).ok()?;
        let time = Self(time.and_utc().timestamp_millis());
        // The parser also accepts spaces, missing zeros and a 60th second.
        (time.format_utc() == text).then_some(time)
    }

    /// The opposite of [`Timestamp::parse_utc`]. Drops the milliseconds.
    pub fn format_utc(self) -> String {
        DateTime::from_timestamp_millis(self.0)
            .map(|time| time.format(LOCAL_FORMAT).to_string())
            .unwrap_or_default()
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
