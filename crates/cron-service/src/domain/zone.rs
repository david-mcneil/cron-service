//! Time zones: what clocks show at some moment, and at which moment they show
//! some time.
//!
//! The second question can have two answers or none. An hour comes twice when
//! clocks are set back, and is skipped when they are set forward. This file has
//! one function for the first of two answers and one for the last, so that the
//! code that uses it has to say which one it means.

use jiff::civil::DateTime;
use jiff::tz::{AmbiguousOffset, TimeZone};
use serde::{Deserialize, Serialize};

use super::Timestamp;

/// A time zone from the IANA database, such as `Europe/Berlin`. The database
/// is part of the program, so all servers of one release have the same rules.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Zone(TimeZone);

impl Zone {
    pub const UTC: Self = Self(TimeZone::UTC);

    pub fn is_utc(&self) -> bool {
        *self == Self::UTC
    }

    pub fn name(&self) -> &str {
        // Every zone comes from the database, so it has a name.
        self.0.iana_name().unwrap_or_default()
    }

    /// What clocks in this zone show at `time`.
    pub fn local(&self, time: Timestamp) -> Option<DateTime> {
        let time = jiff::Timestamp::from_millisecond(time.as_millis()).ok()?;
        Some(self.0.to_datetime(time))
    }

    /// When clocks in this zone show `local` for the first time. `None` if they
    /// skip it because they are set forward.
    pub fn earliest(&self, local: DateTime) -> Option<Timestamp> {
        let time = self.0.to_ambiguous_timestamp(local);
        let is_skipped = matches!(time.offset(), AmbiguousOffset::Gap { .. });
        let time = (!is_skipped).then(|| time.earlier().ok()).flatten()?;
        Some(Timestamp::from_millis(time.as_millisecond()))
    }

    /// When clocks in this zone show `local` for the last time. This differs
    /// from `earliest` for times that are repeated because the clocks are set
    /// back.
    pub fn latest(&self, local: DateTime) -> Option<Timestamp> {
        let time = self.0.to_ambiguous_timestamp(local);
        let is_skipped = matches!(time.offset(), AmbiguousOffset::Gap { .. });
        let time = (!is_skipped).then(|| time.later().ok()).flatten()?;
        Some(Timestamp::from_millis(time.as_millisecond()))
    }
}

impl Default for Zone {
    fn default() -> Self {
        Self::UTC
    }
}

impl TryFrom<String> for Zone {
    type Error = String;

    fn try_from(name: String) -> Result<Self, String> {
        // The library ignores case, and has a zone for names that nobody knows.
        TimeZone::get(&name)
            .ok()
            .filter(|zone| zone.iana_name() == Some(&name) && !zone.is_unknown())
            .map(Self)
            .ok_or_else(|| "a time zone must be a name such as Europe/Berlin or UTC".to_owned())
    }
}

impl From<Zone> for String {
    fn from(zone: Zone) -> Self {
        zone.name().to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::zone;

    #[test]
    fn clock_changes_skip_and_repeat_times() {
        let berlin = zone("Europe/Berlin");
        let local = |text| Timestamp::parse_local(text).unwrap();
        let utc = |text| Timestamp::parse_utc(text);

        let summer = local("2027-07-01T09:00:00");
        assert_eq!(berlin.earliest(summer), utc("2027-07-01T07:00:00"));
        assert_eq!(berlin.latest(summer), utc("2027-07-01T07:00:00"));
        assert_eq!(berlin.local(berlin.latest(summer).unwrap()), Some(summer));

        let skipped = local("2027-03-28T02:30:00");
        assert_eq!(berlin.earliest(skipped), None);
        assert_eq!(berlin.latest(skipped), None);

        let repeated = local("2027-10-31T02:30:00");
        assert_eq!(berlin.earliest(repeated), utc("2027-10-31T00:30:00"));
        assert_eq!(berlin.latest(repeated), utc("2027-10-31T01:30:00"));
    }

    #[test]
    fn zones_have_names_from_the_database() {
        for name in ["UTC", "Europe/Berlin", "America/New_York", "Asia/Kolkata"] {
            assert_eq!(String::from(zone(name)), name);
        }
        for name in [
            "",
            "Berlin",
            "europe/berlin",
            "+02:00",
            "Europe/Atlantis",
            "Etc/Unknown",
        ] {
            assert!(Zone::try_from(name.to_owned()).is_err(), "{name}");
        }
        assert!(zone("UTC").is_utc());
    }

    /// British Columbia, Alberta and Morocco stopped changing their clocks in
    /// 2026. A database from before that is wrong about every winter or summer
    /// since.
    #[test]
    fn the_rules_are_recent() {
        for (name, noon) in [
            ("America/Vancouver", "2027-01-05T19:00:00"),
            ("America/Edmonton", "2027-01-05T18:00:00"),
            ("Africa/Casablanca", "2027-01-05T12:00:00"),
        ] {
            let local = Timestamp::parse_local("2027-01-05T12:00:00").unwrap();
            assert_eq!(
                zone(name).latest(local),
                Timestamp::parse_utc(noon),
                "{name}"
            );
        }
    }
}
