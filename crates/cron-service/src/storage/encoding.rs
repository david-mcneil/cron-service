//! How a schedule is written to the table, and how it is read back.
//!
//! Old and new servers share one table during a deployment, so a change to this
//! file has to follow the rules for that in [`super`]. Nothing here calls the
//! store.

use std::collections::BTreeSet;
use std::time::Duration;

use kv::{Attributes, Changes, Cursor, IndexEntry, KvError, StoredItem};
use serde::{Deserialize, Serialize};
use url::Url;

use super::due::{DueItem, DueTarget};
use super::keys::{hash_of, input_key, schedule_of, tenant_of_due};
use super::{SHARDS_IN_USE, StorageError, attribute, to_attributes};
use crate::domain::{
    ClientToken, Name, Progress, Request, Schedule, ScheduleId, State, Timestamp, Timing,
};

/// Stores charge for a write by the size of the whole item, in steps of this many
/// bytes.
const WRITE_STEP: usize = 1024;

/// How many bytes an item has during an attempt besides what [`size_in_attempt`] adds
/// up: the names of the attributes, the progress, the version and the numbers. A
/// schedule that runs once has less progress to store.
const REST_OF_ONE_EVENT: usize = 348;
/// See [`REST_OF_ONE_EVENT`].
const REST_OF_RECURRING: usize = 462;

/// Hexadecimal digits. If two paths of one host had the same ones, they would only share
/// their pauses.
const PATH_HASH_LENGTH: usize = 16;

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

/// The stored form of what was asked for, with the input.
fn accepted(schedule: &Schedule) -> Accepted {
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
        // Changes with every attempt, so it has an attribute of its own.
        progress: _,
    } = schedule.clone();
    Accepted {
        tenant,
        name,
        request,
        client_token,
        id,
        created_at,
        fire_at: first_fire_at,
        run_delay_ms: Some(run_delay.as_millis() as u64).filter(|delay| *delay > 0),
        timing_since: Some(timing_since).filter(|since| *since != created_at),
    }
}

/// Whether every write of this schedule costs less if its input has an item of its
/// own. That item is written once, and adds a read to each attempt.
pub fn needs_input_apart(schedule: &Schedule) -> Result<bool, KvError> {
    let with_input = size_in_attempt(schedule)?;
    let input = to_json(&schedule.request.target.input)?.len() - to_json(&"")?.len();
    let Schedule {
        tenant, name, id, ..
    } = schedule;
    let input_key = input_key(tenant, name, id, Some(schedule.created_at)).sort;
    let without_input = with_input - input + attribute::INPUT_KEY.len() + input_key.len();
    Ok(with_input.div_ceil(WRITE_STEP) > without_input.div_ceil(WRITE_STEP))
}

/// About how many bytes the item of this schedule has during an attempt, with its
/// input. It is largest then. Only the message of an error and the latest failure can
/// add to it, and most schedules have neither.
fn size_in_attempt(schedule: &Schedule) -> Result<usize, KvError> {
    let rest = match schedule.request.timing {
        Timing::Once(_) => REST_OF_ONE_EVENT,
        Timing::Recurring(_) => REST_OF_RECURRING,
    };
    let (tenant, name) = (schedule.tenant.as_str(), schedule.name.as_str());
    // The tenant is in the key and in an attribute.
    let names = 2 * tenant.len() + name.len() + schedule.request.target.host().len();
    Ok(to_json(&accepted(schedule))?.len() + names + rest)
}

/// The item of a schedule.
pub fn encode(
    schedule: &Schedule,
    input_key: Option<&str>,
    retention: Duration,
) -> Result<Attributes, KvError> {
    let mut accepted = accepted(schedule);
    if input_key.is_some() {
        accepted.request.target.input.clear();
    }
    let shard = shard_of(&schedule.tenant, &schedule.name);
    let mut attributes = to_attributes([
        (attribute::TENANT, schedule.tenant.as_str().into()),
        (
            attribute::CREATED_AT,
            schedule.created_at.as_millis().into(),
        ),
        (
            attribute::TARGET_HOST,
            schedule.request.target.host().into(),
        ),
        (
            attribute::PATH_HASH,
            path_hash(&schedule.request.target.url).into(),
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
    let changing = encode_progress(schedule.created_at, &schedule.progress, retention)?;
    attributes.extend(
        changing
            .into_iter()
            .filter_map(|(name, value)| Some((name, value?))),
    );
    Ok(attributes)
}

/// The attributes that follow from the progress of a schedule. This names
/// all of them every time, so none keeps a value from an earlier state.
///
/// Only a claim leaves two of them alone. The schedule keeps its due time during the
/// attempt, because every change of that costs two writes to the due index. The
/// progress says until when it is claimed, and a schedule with work left does not
/// expire.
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
    let failed_order = progress.failed_at().map(|at| failed_order(at).into());
    let changes = [
        (attribute::STATE, Some(state_name(&progress.state).into())),
        (attribute::PROGRESS, Some(to_json(progress)?.into())),
        (attribute::DUE_AT, due_at),
        (attribute::UNFINISHED_SINCE, unfinished_since),
        (attribute::FAILED_ORDER, failed_order),
        (attribute::EXPIRES_AT, expires_at),
    ];
    let mut changes = Changes::from(changes.map(|(name, value)| (name.to_owned(), value)));
    if matches!(progress.state, State::Delivering { .. }) {
        changes.remove(attribute::DUE_AT);
        changes.remove(attribute::EXPIRES_AT);
    }
    Ok(changes)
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

/// The key names the tenant, and the index carries the host and the path of the target,
/// so a server can apply limits and pauses without reading the schedule.
pub fn to_due(entry: IndexEntry, shard: u32) -> Option<DueItem> {
    let (Some(tenant), Some(due_at)) = (tenant_of_due(&entry.key), entry.sort.as_integer()) else {
        tracing::warn!(key = ?entry.key, "the due index lists something that is never due");
        return None;
    };
    let included = |name| {
        let value = entry.included.get(name).and_then(|value| value.as_str());
        value.unwrap_or_default().to_owned()
    };
    Some(DueItem {
        target: DueTarget {
            tenant,
            host: included(attribute::TARGET_HOST),
        },
        path_hash: included(attribute::PATH_HASH),
        key: entry.key,
        due_at: Timestamp::from_millis(due_at),
        shard,
    })
}

/// Tells the endpoints of a target apart in the due index. The path itself can be so long
/// that it would make writes to the index cost more.
pub fn path_hash(url: &Url) -> String {
    let mut hash = hash_of(url.path());
    hash.truncate(PATH_HASH_LENGTH);
    hash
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

/// Like [`pick_shard`], but one that is not among those `held`, unless these are all.
pub fn pick_other_shard(held: &BTreeSet<u32>, fraction: f64) -> u32 {
    let others = (0..SHARDS_IN_USE).filter(|shard| !held.contains(shard));
    let others: Vec<u32> = others.collect();
    let index = (fraction * others.len() as f64) as usize;
    let other = others.get(index).or(others.last());
    other.copied().unwrap_or_else(|| pick_shard(fraction))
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
    use kv::Value;

    use super::super::keys::schedule_key;
    use super::*;
    use crate::domain::{PastRun, Recurrence, Run};
    use crate::test_support::{name, seconds, test_schedule, zone};

    const NOW: i64 = 1_800_000_000;

    /// A schedule during an attempt, with values as long as real ones are.
    fn in_attempt(is_recurring: bool, url: &str, input: &str) -> Schedule {
        let id = "0123456789abcdef".repeat(2);
        let mut schedule = test_schedule("send-weekly-report-4711");
        schedule.tenant = name("customer-4711");
        schedule.id = id.clone().into();
        schedule.created_at = seconds(NOW);
        schedule.timing_since = seconds(NOW);
        schedule.request.target.url = url.parse().unwrap();
        schedule.request.target.input = input.to_owned();
        schedule.progress = Progress {
            attempts: 1,
            state: State::Delivering {
                claimed_until: seconds(NOW),
                claim_id: id.into(),
            },
            ..Progress::waiting_until(seconds(NOW))
        };
        if is_recurring {
            schedule.request.timing = Timing::Recurring(Recurrence {
                rule: "rate(5 minutes)".to_owned().try_into().unwrap(),
                start: None,
                end: None,
                window_minutes: 0,
            });
            schedule.request.zone = zone("Europe/Berlin");
            schedule.progress.run = Some(Run {
                time: seconds(NOW),
                last: Some(PastRun {
                    time: seconds(NOW),
                    attempts: 1,
                    finished_at: seconds(NOW),
                    error: None,
                }),
            });
        }
        schedule
    }

    /// The size of the item by the rules of DynamoDB, with what the adapter adds.
    fn size_of_item(schedule: &Schedule, input_key: Option<&str>) -> usize {
        let key = schedule_key(&schedule.tenant, &schedule.name);
        let version = "_version".len() + 36;
        let keys = "_pk".len() + key.partition.len() + "_sk".len() + key.sort.len();
        let mut attributes = encode(schedule, input_key, Duration::ZERO).unwrap();
        // It has kept this one since before the attempt.
        attributes.insert(attribute::DUE_AT.to_owned(), (NOW * 1000).into());
        let size = |(name, value): (&String, &Value)| {
            name.len()
                + match value {
                    Value::String(text) => text.len(),
                    Value::Integer(number) => number.to_string().len().div_ceil(2) + 1,
                }
        };
        version + keys + attributes.iter().map(size).sum::<usize>()
    }

    /// If this fails after an attribute was added, the constants have to follow.
    #[test]
    fn the_size_of_a_schedule_is_known_before_it_is_stored() {
        let long = format!("https://a.long.name.example.com/{}", "x".repeat(700));
        for is_recurring in [false, true] {
            for url in ["https://example.com/hook", &long] {
                for input in ["", r#"{"a":"b"}"#, &"x".repeat(1000)] {
                    let schedule = in_attempt(is_recurring, url, input);
                    let (known, real) = (
                        size_in_attempt(&schedule).unwrap(),
                        size_of_item(&schedule, None),
                    );
                    assert!(known.abs_diff(real) <= 5, "{known} {real}");
                }
            }
        }
    }

    #[test]
    fn an_input_is_stored_apart_if_that_makes_each_write_cheaper() {
        let usual = "https://example.com/hook";
        let url_of = |length: usize| format!("{usual}/{}", "x".repeat(length));
        let text = |length: usize| "x".repeat(length);
        for (is_recurring, url, input, is_apart) in [
            (false, usual.to_owned(), text(0), false),
            (false, usual.to_owned(), text(250), false),
            (false, usual.to_owned(), text(350), true),
            // Has more progress to store.
            (true, usual.to_owned(), text(100), false),
            (true, usual.to_owned(), text(250), true),
            // Each quotation mark takes two bytes in the item.
            (true, usual.to_owned(), "\"".repeat(100), true),
            // Two steps with the input, and also with the key of an input.
            (true, url_of(130), text(100), false),
            (true, url_of(700), text(100), false),
            (true, url_of(700), text(700), true),
        ] {
            let schedule = in_attempt(is_recurring, &url, &input);
            let case = format!("{is_recurring} {} {}", url.len(), input.len());
            assert_eq!(needs_input_apart(&schedule).unwrap(), is_apart, "{case}");

            let steps = |key| size_of_item(&schedule, key).div_ceil(WRITE_STEP);
            let key = format!("input{}t{NOW}000", schedule.id);
            assert_eq!(steps(None) > steps(Some(&key)), is_apart, "{case}");
        }
    }

    #[test]
    fn every_shard_in_use_can_be_picked() {
        let picked: std::collections::BTreeSet<_> = (0..1000)
            .map(|i| pick_shard(f64::from(i) / 1000.0))
            .collect();
        assert_eq!(picked, (0..SHARDS_IN_USE).collect());
        assert_eq!(pick_shard(1.0), SHARDS_IN_USE - 1);
    }

    #[test]
    fn every_shard_can_be_picked_that_is_not_held() {
        let all: BTreeSet<_> = (0..SHARDS_IN_USE).collect();
        let picked_beside = |held: &BTreeSet<u32>| -> BTreeSet<u32> {
            let fractions = (0..=1000).map(|i| f64::from(i) / 1000.0);
            fractions.map(|f| pick_other_shard(held, f)).collect()
        };
        for held in [0..0, 0..85, 85..171, 171..256, 1..256] {
            let held: BTreeSet<_> = held.collect();
            assert_eq!(picked_beside(&held), &all - &held);
        }
        // A server on its own has no other shards to choose from.
        assert_eq!(picked_beside(&all), all);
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
