//! When a schedule runs, and the text in which callers say it.

use std::time::Duration;

use thiserror::Error;

use super::{Recurrence, Rule, Timestamp, Window, WindowError, Zone};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Timing {
    /// One event, at some moment in the window.
    Once(Window),
    Recurring(Recurrence),
}

impl Timing {
    /// At most how many runs a schedule with this timing has in a day.
    pub fn runs_per_day(&self) -> usize {
        match self {
            Self::Once(_) => 1,
            Self::Recurring(recurrence) => recurrence.runs_per_day(),
        }
    }
}

/// A timing as a caller writes it, in the forms of EventBridge Scheduler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WrittenTiming {
    /// `at(2027-01-05T13:00:00)`, `rate(...)` or `cron(...)`.
    pub expression: String,
    /// `2027-01-05T13:00:00`, in UTC whatever the zone. So is `end`.
    pub start: Option<String>,
    pub end: Option<String>,
    pub window_minutes: u32,
}

/// Which part of a written timing is wrong. The texts are for the person who
/// wrote it.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TimingError {
    #[error("{0}")]
    Expression(String),
    #[error("a start and an end are only allowed with rate and cron expressions")]
    DatesOfOneEvent,
    #[error(
        "a start and an end must have the form yyyy-mm-ddThh:mm:00 and be before 9999-12-30. \
         Without an end, a schedule goes on"
    )]
    Date,
    #[error(transparent)]
    Window(#[from] WindowError),
}

impl WrittenTiming {
    /// Puts together what the parts say. One that makes no sense with the
    /// expression is an error.
    pub fn read(self, zone: &Zone) -> Result<Timing, TimingError> {
        if self.expression.starts_with("at(") {
            if self.start.is_some() || self.end.is_some() {
                return Err(TimingError::DatesOfOneEvent);
            }
            let length = Duration::from_secs(u64::from(self.window_minutes) * 60);
            let time = read_at(&self.expression, zone).map_err(TimingError::Expression)?;
            return Ok(Timing::Once(Window::new(time, length)?));
        }
        let rule = Rule::try_from(self.expression).map_err(TimingError::Expression)?;
        let read_date = |date: Option<String>| {
            let read = |text: String| {
                Timestamp::parse_local(&text)
                    .filter(|local| local.second() == 0)
                    .and_then(|local| Zone::UTC.latest(local))
                    .ok_or(TimingError::Date)
            };
            date.map(read).transpose()
        };
        Ok(Timing::Recurring(Recurrence {
            rule,
            start: read_date(self.start)?,
            end: read_date(self.end)?,
            window_minutes: self.window_minutes,
        }))
    }
}

impl Timing {
    /// The text that gives this timing when it is read in the same zone.
    pub fn write(self, zone: &Zone) -> WrittenTiming {
        let write_date = |date: Option<Timestamp>| date.map(Timestamp::format_utc);
        match self {
            Self::Once(window) => WrittenTiming {
                expression: format!("at({})", window.start().format_local(zone)),
                start: None,
                end: None,
                window_minutes: (window.length().as_secs() / 60) as u32,
            },
            Self::Recurring(recurrence) => WrittenTiming {
                expression: recurrence.rule.into(),
                start: write_date(recurrence.start),
                end: write_date(recurrence.end),
                window_minutes: recurrence.window_minutes,
            },
        }
    }
}

/// Reads `at(2027-01-05T13:00:00)`. Of a time that comes twice because the
/// clocks are set back, this is the second one, as for cron expressions.
fn read_at(expression: &str, zone: &Zone) -> Result<Timestamp, String> {
    let local = expression
        .strip_prefix("at(")
        .and_then(|rest| rest.strip_suffix(')'))
        .and_then(Timestamp::parse_local)
        .filter(|local| local.second() == 0)
        .ok_or("a time must have the form at(yyyy-mm-ddThh:mm:00), with a whole minute")?;
    zone.latest(local).ok_or_else(|| {
        format!(
            "this time does not exist in {}. The clocks skip it, or it is too far ahead",
            zone.name()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::zone;

    fn written(expression: &str) -> WrittenTiming {
        WrittenTiming {
            expression: expression.to_owned(),
            start: None,
            end: None,
            window_minutes: 5,
        }
    }

    #[test]
    fn a_timing_is_written_as_it_was_read() {
        let paris = zone("Europe/Paris");
        let recurring = WrittenTiming {
            start: Some("2027-01-05T13:00:00".to_owned()),
            end: Some("2027-02-05T13:00:00".to_owned()),
            ..written("cron(0/5 9-17 ? * MON-FRI *)")
        };
        for timing in [
            written("at(2027-07-01T09:00:00)"),
            written("rate(5 minutes)"),
            recurring,
        ] {
            let read = timing.clone().read(&paris).unwrap();
            assert_eq!(read.write(&paris), timing);
        }
    }

    #[test]
    fn a_time_is_in_the_zone_and_a_date_in_utc() {
        let paris = zone("Europe/Paris");
        let Ok(Timing::Once(window)) = written("at(2027-07-01T09:00:00)").read(&paris) else {
            panic!("it runs once");
        };
        assert_eq!(window.start().format_utc(), "2027-07-01T07:00:00");
        let start = Some("2027-07-01T09:00:00".to_owned());
        let recurring = WrittenTiming {
            start: start.clone(),
            ..written("rate(1 day)")
        };
        let Ok(Timing::Recurring(recurrence)) = recurring.read(&paris) else {
            panic!("it runs every day");
        };
        assert_eq!(recurrence.start.map(Timestamp::format_utc), start);
    }

    #[test]
    fn what_cannot_be_read_is_an_error() {
        let paris = zone("Europe/Paris");
        for expression in [
            "at(tomorrow)",
            "at(2027-01-05T13:00:00Z)",
            "at(2027-01-05T13:00:01)",
            "at(2027-03-28T02:30:00)",
            "at(9999-12-31T23:59:00)",
            "2027-01-05T13:00:00",
            "rate(30 seconds)",
        ] {
            let read = written(expression).read(&paris);
            assert!(
                matches!(read, Err(TimingError::Expression(_))),
                "{expression}"
            );
        }
        let with_end = |expression, end: &str| {
            let timing = WrittenTiming {
                end: Some(end.to_owned()),
                ..written(expression)
            };
            timing.read(&paris)
        };
        let once = with_end("at(2027-01-05T13:00:00)", "2027-01-05T13:00:00");
        assert_eq!(once, Err(TimingError::DatesOfOneEvent));
        for end in ["soon", "2027-02-05T13:00:30", "9999-12-31T23:59:00"] {
            assert_eq!(
                with_end("rate(1 day)", end),
                Err(TimingError::Date),
                "{end}"
            );
        }
    }
}
