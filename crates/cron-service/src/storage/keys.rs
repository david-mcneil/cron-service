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
const INPUT: &str = "input";

/// What the guard has to know about an item before it is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Schedule,
    /// A large input, which has an item of its own.
    Input,
    /// Something that a tenant or an operator can add again, such as a target, or
    /// that servers renew all the time, such as a lease.
    Other,
}

pub fn kind_of(key: &Key) -> Kind {
    match key.partition.split(SEPARATOR).next() {
        Some(SCHEDULE) => Kind::Schedule,
        Some(INPUT) => Kind::Input,
        _ => Kind::Other,
    }
}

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

/// The key of a large input. An update that brings another input writes it beside
/// the old one.
///
/// Inputs have partitions apart from those of schedules. A server has to delete
/// inputs and never deletes a schedule, and access rights can only tell the two
/// apart by their partitions.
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
    let partition = partition([INPUT, tenant.as_str(), name.as_str()]);
    Key::new(partition, sort)
}

/// The key of the input that a schedule with the key `schedule` refers to by
/// `sort`.
pub fn input_key_of_schedule(schedule: &Key, sort: &str) -> Key {
    Key::new(with_kind(schedule, INPUT), sort)
}

/// The key of the schedule that an input belongs to.
pub fn schedule_key_of_input(input: &Key) -> Key {
    Key::new(with_kind(input, SCHEDULE), SCHEDULE)
}

/// The partition for another kind of item of the same tenant and name.
fn with_kind(key: &Key, kind: &str) -> String {
    match key.partition.split_once(SEPARATOR) {
        Some((_, tenant_and_name)) => partition([kind, tenant_and_name]),
        None => kind.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::name;

    #[test]
    fn an_input_and_its_schedule_are_found_from_each_other() {
        let (tenant, schedule) = (name("acme"), name("a.b"));
        let input = input_key(&tenant, &schedule, &"1f".to_owned().into(), None);
        let key = schedule_key(&tenant, &schedule);
        assert_ne!(input.partition, key.partition);
        assert_eq!(
            (kind_of(&key), kind_of(&input)),
            (Kind::Schedule, Kind::Input)
        );
        assert_eq!(schedule_key_of_input(&input), key);
        assert_eq!(input_key_of_schedule(&key, &input.sort), input);
        assert_eq!(kind_of(&Key::new("hosts", "input")), Kind::Other);
    }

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
