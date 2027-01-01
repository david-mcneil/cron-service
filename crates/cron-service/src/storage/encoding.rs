//! How a schedule is written to the table, and how it is read back.
//!
//! Old and new servers share one table during a deployment, so a change to this
//! file has to follow the rules for that in [`super`]. Nothing here calls the
//! store.

use std::time::Duration;

use kv::{Attributes, Changes, Cursor, IndexEntry, KvError, StoredItem};
use serde::{Deserialize, Serialize};

use super::due::{DueSchedule, DueTarget};
use super::keys::schedule_of;
use super::{SHARDS_IN_USE, StorageError, attribute, to_attributes};
use crate::domain::{ClientToken, Name, Progress, Request, Schedule, ScheduleId, State, Timestamp};

/// The stored form of what was asked for, which only an update changes. The
/// input is empty here if it has an item of its own.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Accepted {
    tenant: Name,
    name: Name,
    request: Request,
    client_token: Option<ClientToken>,
    id: ScheduleId,
    created_at: Timestamp,
    /// When it fires for the first time.
    fire_at: Timestamp,
    /// Is left out if it is zero, as for every schedule that runs once. Older
    /// releases can read those.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    run_delay_ms: Option<u64>,
    /// Is left out if it is the time of creation, as until the first update.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timing_since: Option<Timestamp>,
}

/// The item of a schedule.
pub fn encode(
    schedule: &Schedule,
    input_key: Option<&str>,
    retention: Duration,
) -> Result<Attributes, KvError> {
    // Names every field, so a new one cannot be forgotten here.
    let Schedule {
        tenant,
        name,
        request,
        client_token,
        id,
        created_at,
        timing_since,
        first_fire_at,
        run_delay,
        progress,
    } = schedule.clone();
    let mut accepted = Accepted {
        tenant,
        name,
        request,
        client_token,
        id,
        created_at,
        fire_at: first_fire_at,
        run_delay_ms: Some(run_delay.as_millis() as u64).filter(|delay| *delay > 0),
        timing_since: Some(timing_since).filter(|since| *since != created_at),
    };
    if input_key.is_some() {
        accepted.request.target.input.clear();
    }
    let shard = shard_of(&schedule.tenant, &schedule.name);
    let mut attributes = to_attributes([
        (attribute::TENANT, schedule.tenant.as_str().into()),
        (attribute::CREATED_AT, created_at.as_millis().into()),
        (
            attribute::TARGET_HOST,
            schedule.request.target.host().into(),
        ),
        (attribute::DUE_SHARD, i64::from(shard).into()),
        (
            attribute::RUNS_PER_DAY,
            (schedule.request.timing.runs_per_day() as i64).into(),
        ),
        (attribute::SCHEDULE, to_json(&accepted)?.into()),
    ]);
    if let Some(input_key) = input_key {
        attributes.insert(attribute::INPUT_KEY.to_owned(), input_key.into());
    }
    let changing = encode_progress(created_at, &progress, retention)?;
    attributes.extend(
        changing
            .into_iter()
            .filter_map(|(name, value)| Some((name, value?))),
    );
    Ok(attributes)
}

/// The attributes that follow from the progress of a schedule. This names
/// all of them every time, so none keeps a value from an earlier state.
pub fn encode_progress(
    created_at: Timestamp,
    progress: &Progress,
    retention: Duration,
) -> Result<Changes, KvError> {
    let due_at = progress.due_at().map(|at| at.as_millis().into());
    let unfinished_since = progress
        .finished_at()
        .is_none()
        .then(|| created_at.as_millis().into());
    let expires_at = progress
        .finished_at()
        .map(|at| at.plus(retention).as_seconds().into());
    let failed_order = match progress.state {
        State::Failed { at } => Some(failed_order(at).into()),
        State::Scheduled { .. }
        | State::Delivering { .. }
        | State::Delivered { .. }
        | State::Canceled { .. } => None,
    };
    let changes = [
        (attribute::STATE, Some(state_name(&progress.state).into())),
        (attribute::PROGRESS, Some(to_json(progress)?.into())),
        (attribute::DUE_AT, due_at),
        (attribute::UNFINISHED_SINCE, unfinished_since),
        (attribute::FAILED_ORDER, failed_order),
        (attribute::EXPIRES_AT, expires_at),
    ];
    Ok(changes.map(|(name, value)| (name.to_owned(), value)).into())
}

/// Rebuilds a schedule from its item alone. The input is empty if it has an
/// item of its own.
pub fn decode_item(item: &StoredItem) -> Result<Schedule, StorageError> {
    let Accepted {
        tenant,
        name,
        request,
        client_token,
        id,
        created_at,
        fire_at,
        run_delay_ms,
        timing_since,
    } = serde_json::from_str(text(item, attribute::SCHEDULE)?)
        .map_err(|error| unreadable(item, error.to_string()))?;
    let progress = serde_json::from_str(text(item, attribute::PROGRESS)?)
        .map_err(|error| unreadable(item, error.to_string()))?;
    Ok(Schedule {
        tenant,
        name,
        request,
        client_token,
        id,
        created_at,
        timing_since: timing_since.unwrap_or(created_at),
        first_fire_at: fire_at,
        run_delay: Duration::from_millis(run_delay_ms.unwrap_or(0)),
        progress,
    })
}

/// An attribute without which an item cannot be read.
pub fn text<'a>(item: &'a StoredItem, name: &str) -> Result<&'a str, StorageError> {
    item.attributes
        .get(name)
        .and_then(|value| value.as_str())
        .ok_or_else(|| unreadable(item, format!("it has no {name:?}")))
}

/// The error for an item that this service cannot have written like this. It
/// names the key, so that an operator can find the item.
pub fn unreadable(item: &StoredItem, reason: String) -> StorageError {
    StorageError::Unreadable {
        key: item.key.clone(),
        reason,
    }
}

/// See [`attribute::FAILED_ORDER`].
pub fn failed_order(at: Timestamp) -> i64 {
    at.as_millis().saturating_neg()
}

/// The name and the sort value of a place in an index that lists the schedules
/// of a tenant.
pub fn to_list_position(tenant: &Name, cursor: &Cursor) -> Result<(Name, i64), KvError> {
    let (sort, key) = cursor.index_position()?;
    match (schedule_of(&key), sort.parse()) {
        (Some((owner, name)), Ok(sort)) if owner == *tenant => Ok((name, sort)),
        _ => Err(KvError::Invalid(format!(
            "an index of schedules lists {key:?}, which is not one"
        ))),
    }
}

fn to_json(value: &impl Serialize) -> Result<String, KvError> {
    serde_json::to_string(value).map_err(|error| KvError::Invalid(error.to_string()))
}

/// Whether an item counts as deleted. The store deletes it in its own time,
/// which can take days.
pub fn has_expired(item: &StoredItem, now: Timestamp) -> bool {
    item.attributes
        .get(attribute::EXPIRES_AT)
        .and_then(|value| value.as_integer())
        .is_some_and(|expires_at| expires_at <= now.as_seconds())
}

/// The key names the tenant and the index carries the target's host, so a
/// server can apply the limits of both without reading the schedule.
pub fn to_due(entry: IndexEntry, shard: u32) -> Option<DueSchedule> {
    let (Some((tenant, _)), Some(due_at)) = (schedule_of(&entry.key), entry.sort.as_integer())
    else {
        tracing::warn!(key = ?entry.key, "the due index lists something that is not a schedule");
        return None;
    };
    let host = entry
        .included
        .get(attribute::TARGET_HOST)
        .and_then(|host| host.as_str())
        .unwrap_or_default();
    Some(DueSchedule {
        key: entry.key,
        target: DueTarget {
            tenant,
            host: host.to_owned(),
        },
        due_at: Timestamp::from_millis(due_at),
        shard,
    })
}

/// The shard for a new schedule: the FNV-1a hash of its tenant and name. It
/// is simple and, unlike the standard library's hasher, never changes.
pub fn shard_of(tenant: &Name, name: &Name) -> u32 {
    let bytes = tenant
        .as_str()
        .bytes()
        .chain(*b"~")
        .chain(name.as_str().bytes());
    let hash = bytes.fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    });
    // The low bits of this hash depend only on the low bits of the text. Names
    // that contain the same number twice would leave some shards empty.
    (hash ^ (hash >> 16)) % SHARDS_IN_USE
}

/// One of the shards that schedules are put in, given a `fraction` from 0 up
/// to, but not including, 1.
pub fn pick_shard(fraction: f64) -> u32 {
    ((fraction * f64::from(SHARDS_IN_USE)) as u32).min(SHARDS_IN_USE - 1)
}

fn state_name(state: &State) -> &'static str {
    match state {
        State::Scheduled { .. } => "scheduled",
        State::Delivering { .. } => "delivering",
        State::Delivered { .. } => "delivered",
        State::Failed { .. } => "failed",
        State::Canceled { .. } => "canceled",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_shard_in_use_can_be_picked() {
        let picked: std::collections::BTreeSet<_> = (0..1000)
            .map(|i| pick_shard(f64::from(i) / 1000.0))
            .collect();
        assert_eq!(picked, (0..SHARDS_IN_USE).collect());
        assert_eq!(pick_shard(1.0), SHARDS_IN_USE - 1);
    }

    #[test]
    fn shards_are_stable_and_evenly_used() {
        let shard = |name: &str| shard_of(&"acme".try_into().unwrap(), &name.try_into().unwrap());
        assert_eq!(
            [shard("a"), shard("b"), shard("invoice-42")],
            [149, 96, 166]
        );
        let once = |number: u32| format!("job-{number}");
        let twice = |number: u32| format!("job-{number}-reminder-{number}");
        for to_name in [once, twice] {
            let mut counts = [0; SHARDS_IN_USE as usize];
            (0..1000 * SHARDS_IN_USE)
                .for_each(|number| counts[shard(&to_name(number)) as usize] += 1);
            let is_even = counts.iter().all(|count| (800..=1200).contains(count));
            assert!(is_even, "{counts:?}");
        }
    }
}
