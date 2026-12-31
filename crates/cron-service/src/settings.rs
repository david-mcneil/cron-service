//! What the parts of a server share for reading and checking their settings.
//!
//! Each part has a `Settings` type that is read from its section of the
//! configuration file, with its defaults and the rules between its values.

use std::time::Duration;

use serde::{Deserialize, Deserializer};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Reads a setting whose name ends in `_ms`.
pub fn milliseconds<'de, D: Deserializer<'de>>(value: D) -> Result<Duration, D::Error> {
    u64::deserialize(value).map(Duration::from_millis)
}

/// Reads a setting whose name ends in `_days`.
pub fn days<'de, D: Deserializer<'de>>(value: D) -> Result<Duration, D::Error> {
    u32::deserialize(value).map(|days| days * DAY)
}

/// Returns `message` unless `condition` is true.
pub fn require(condition: bool, message: impl FnOnce() -> String) -> Result<(), String> {
    if condition { Ok(()) } else { Err(message()) }
}

/// Checks the settings that must not be zero, each given by its name and
/// whether it is more than that.
pub fn require_positive(settings: &[(&str, bool)]) -> Result<(), String> {
    for (name, is_positive) in settings {
        require(*is_positive, || format!("{name} must be greater than 0"))?;
    }
    Ok(())
}

/// Checks a setting against the most that a server can work with.
pub fn require_at_most(name: &str, value: usize, most: usize) -> Result<(), String> {
    require(value <= most, || format!("{name} must be at most {most}"))
}
