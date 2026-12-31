//! How the keys are made under which items are stored in the table.
//!
//! The parts of a partition key are separated by `~`. A [`Name`] cannot contain
//! it, and it never has to be encoded in a URL, so it stays readable wherever
//! keys are shown or sent. Sort keys consist of letters and digits, because
//! Cosmos DB advises that for the ID of an item. Anything else, such as a host
//! name, is stored under its hash.

use kv::Key;
use sha2::{Digest, Sha256};

use crate::domain::{Name, ScheduleId, Timestamp};

const SEPARATOR: &str = "~";
const SCHEDULE: &str = "schedule";

/// Joins the parts of a partition key. No part can contain the separator, so
/// different parts never give the same key.
pub fn partition<const N: usize>(parts: [&str; N]) -> String {
    parts.join(SEPARATOR)
}

/// Stands for a text that a sort key cannot contain.
pub fn hash_of(text: &str) -> String {
    let hash = Sha256::digest(text);
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Each schedule has a partition to itself, so writes spread over the store
/// however the schedules are divided between tenants.
pub fn schedule_key(tenant: &Name, name: &Name) -> Key {
    let partition = partition([SCHEDULE, tenant.as_str(), name.as_str()]);
    Key::new(partition, SCHEDULE)
}

/// The tenant and the name of the schedule that has this key.
pub fn schedule_of(key: &Key) -> Option<(Name, Name)> {
    let mut parts = key.partition.split(SEPARATOR);
    let (kind, tenant, name) = (parts.next()?, parts.next()?, parts.next()?);
    if kind != SCHEDULE || parts.next().is_some() {
        return None;
    }
    Some((tenant.try_into().ok()?, name.try_into().ok()?))
}

/// The key of a large input, which is in the partition of its schedule. An
/// update that brings another input writes it beside the old one.
pub fn input_key(
    tenant: &Name,
    name: &Name,
    id: &ScheduleId,
    updated_at: Option<Timestamp>,
) -> Key {
    // An ID is a hexadecimal number, so `t` ends it.
    let sort = match updated_at {
        Some(time) => format!("input{id}t{}", time.as_millis()),
        None => format!("input{id}"),
    };
    Key::new(schedule_key(tenant, name).partition, sort)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::name;

    #[test]
    fn a_schedule_is_found_from_its_key() {
        let key = schedule_key(&name("a-cme"), &name("in.voice_1"));
        assert_eq!(key, Key::new("schedule~a-cme~in.voice_1", "schedule"));
        assert_eq!(schedule_of(&key), Some((name("a-cme"), name("in.voice_1"))));
        for other in ["servers", "schedule~a", "schedule~a~b~c", "keys~a~b"] {
            assert_eq!(schedule_of(&Key::new(other, "schedule")), None, "{other}");
        }
    }
}
