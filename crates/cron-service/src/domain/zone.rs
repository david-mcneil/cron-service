use chrono::{DateTime, NaiveDateTime, TimeZone};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

use super::Timestamp;

/// A time zone from the IANA database, such as `Europe/Berlin`. The database
/// is part of the program, so all servers of one release have the same rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Zone(Tz);

impl Zone {
    pub const UTC: Self = Self(Tz::UTC);

    pub fn is_utc(&self) -> bool {
        *self == Self::UTC
    }

    pub fn name(self) -> &'static str {
        self.0.name()
    }

    /// What clocks in this zone show at `time`.
    pub fn local(self, time: Timestamp) -> Option<NaiveDateTime> {
        let time = DateTime::from_timestamp_millis(time.as_millis())?;
        Some(time.with_timezone(&self.0).naive_local())
    }

    /// When clocks in this zone show `local` for the first time. `None` if they
    /// skip it because they are set forward.
    pub fn earliest(self, local: NaiveDateTime) -> Option<Timestamp> {
        let time = self.0.from_local_datetime(&local).earliest()?;
        Some(Timestamp::from_millis(time.timestamp_millis()))
    }

    /// When clocks in this zone show `local` for the last time. This differs
    /// from `earliest` for times that are repeated because the clocks are set
    /// back.
    pub fn latest(self, local: NaiveDateTime) -> Option<Timestamp> {
        let time = self.0.from_local_datetime(&local).latest()?;
        Some(Timestamp::from_millis(time.timestamp_millis()))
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
        name.parse()
            .map(Self)
            .map_err(|_| "a time zone must be a name such as Europe/Berlin or UTC".to_owned())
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
        for name in ["", "Berlin", "+02:00", "Europe/Atlantis"] {
            assert!(Zone::try_from(name.to_owned()).is_err(), "{name}");
        }
        assert!(zone("UTC").is_utc());
    }
}
