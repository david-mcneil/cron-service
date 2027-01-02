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

/// The sort key of every schedule, which has a partition to itself.
const SCHEDULE: &str = "schedule";

/// What an item is. The partition key begins with it, so the guard can tell from
/// the key which rules a write has to keep to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Schedule,
    /// An input that has an item of its own.
    Input,
    /// The lease on a shard, or a server that runs.
    Server,
    ApiKey,
    Target,
    HostRule,
    /// Where a tenant wants to be told of its failures.
    MessageSetting,
}

impl Kind {
    /// The guard refuses to write items of a kind that is missing here.
    const ALL: [Self; 7] = [
        Self::Schedule,
        Self::Input,
        Self::Server,
        Self::ApiKey,
        Self::Target,
        Self::HostRule,
        Self::MessageSetting,
    ];

    /// The first part of the partition key.
    fn prefix(self) -> &'static str {
        match self {
            Self::Schedule => "schedule",
            Self::Input => "input",
            Self::Server => "servers",
            Self::ApiKey => "api-keys",
            Self::Target => "targets",
            Self::HostRule => "hosts",
            Self::MessageSetting => "failure-messages",
        }
    }
}

/// `None` if this service has no items with such a key.
pub fn kind_of(key: &Key) -> Option<Kind> {
    let prefix = key.partition.split(SEPARATOR).next()?;
    Kind::ALL.into_iter().find(|kind| kind.prefix() == prefix)
}

/// The partition key for items of a kind. No part can contain the separator, so
/// different parts never give the same key.
pub fn partition<const N: usize>(kind: Kind, parts: [&str; N]) -> String {
    let parts = parts.into_iter().flat_map(|part| [SEPARATOR, part]);
    std::iter::once(kind.prefix()).chain(parts).collect()
}

/// Stands for a text that a sort key cannot contain.
pub fn hash_of(text: &str) -> String {
    let hash = Sha256::digest(text);
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Each schedule has a partition to itself, so writes spread over the store
/// however the schedules are divided between tenants.
pub fn schedule_key(tenant: &Name, name: &Name) -> Key {
    let partition = partition(Kind::Schedule, [tenant.as_str(), name.as_str()]);
    Key::new(partition, SCHEDULE)
}

/// The tenant and the name of the schedule that has this key.
pub fn schedule_of(key: &Key) -> Option<(Name, Name)> {
    let mut parts = key.partition.split(SEPARATOR);
    let (_, tenant, name) = (parts.next()?, parts.next()?, parts.next()?);
    if kind_of(key) != Some(Kind::Schedule) || parts.next().is_some() {
        return None;
    }
    Some((tenant.try_into().ok()?, name.try_into().ok()?))
}

/// The key of the message setting of a tenant, which has a partition to itself as a
/// schedule does.
pub fn message_setting_key(tenant: &Name) -> Key {
    let partition = partition(Kind::MessageSetting, [tenant.as_str()]);
    Key::new(partition, "setting")
}

/// The tenant that an item in the due index belongs to, which can be a schedule or a
/// message setting.
pub fn tenant_of_due(key: &Key) -> Option<Name> {
    if let Some((tenant, _)) = schedule_of(key) {
        return Some(tenant);
    }
    let (_, tenant) = key.partition.split_once(SEPARATOR)?;
    let tenant = tenant.try_into().ok()?;
    (*key == message_setting_key(&tenant)).then_some(tenant)
}

/// The key of an input that has an item of its own. An update that brings another
/// input writes it beside the old one.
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
    let partition = partition(Kind::Input, [tenant.as_str(), name.as_str()]);
    Key::new(partition, sort)
}

/// The key of the input that a schedule with the key `schedule` refers to by
/// `sort`.
pub fn input_key_of_schedule(schedule: &Key, sort: &str) -> Key {
    Key::new(with_kind(schedule, Kind::Input), sort)
}

/// The key of the schedule that an input belongs to.
pub fn schedule_key_of_input(input: &Key) -> Key {
    Key::new(with_kind(input, Kind::Schedule), SCHEDULE)
}

/// The partition for another kind of item of the same tenant and name.
fn with_kind(key: &Key, kind: Kind) -> String {
    match key.partition.split_once(SEPARATOR) {
        Some((_, tenant_and_name)) => partition(kind, [tenant_and_name]),
        None => partition(kind, []),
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
        assert_eq!(schedule_key_of_input(&input), key);
        assert_eq!(input_key_of_schedule(&key, &input.sort), input);
    }

    #[test]
    fn the_kind_of_an_item_is_found_from_its_key() {
        for kind in Kind::ALL {
            for partition in [partition(kind, []), partition(kind, ["a", "schedule"])] {
                assert_eq!(kind_of(&Key::new(partition, "input")), Some(kind));
            }
        }
        for unknown in [
            "",
            "schedules~a~b",
            "Schedule~a~b",
            "a~schedule",
            "schedule-a",
        ] {
            assert_eq!(kind_of(&Key::new(unknown, "schedule")), None, "{unknown}");
        }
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

    #[test]
    fn a_due_item_says_which_tenant_it_belongs_to() {
        let tenant = name("a-cme");
        for key in [
            schedule_key(&tenant, &name("b")),
            message_setting_key(&tenant),
        ] {
            assert_eq!(tenant_of_due(&key), Some(tenant.clone()), "{key:?}");
        }
        for other in [
            "servers",
            "failure-messages",
            "failure-messages~a~b",
            "targets~a",
        ] {
            assert_eq!(tenant_of_due(&Key::new(other, "setting")), None, "{other}");
        }
    }
}
