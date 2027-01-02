//! Checks that the samples in `architecture.html` are what the service stores.
//!
//! People use them to understand the table, or compare them with an item that they
//! are looking at. The test stores the same things with the functions that the
//! service uses, and looks for each value in the page.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use kv::{IndexQuery, KvStore, MemoryStore, PartitionQuery, StoredItem, Value};

use super::*;
use crate::domain::{
    ApiKey, Claim, FirstRun, HostAccess, HostRule, KeyHash, MessageProgress, MessageSetting,
    Recurrence, RegisteredTarget, Registration, Request, RetryPolicy, Schedule, ServerId, Target,
    Timestamp, Timing, Transition, Window, Zone,
};
use crate::test_support::{name, page, texts, zone};

/// As in the example configuration.
const RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The page has only the beginning of a longer text.
const LONGEST_SHOWN: usize = 1000;

/// Where the second event is moved to before its retry.
const OTHER_SHARD: u32 = 201;

fn at(time: &str) -> Timestamp {
    let time: jiff::Timestamp = time.parse().unwrap();
    Timestamp::from_millis(time.as_millisecond())
}

/// An ID that looks like a random one.
fn id<T: From<String>>(text: &str) -> T {
    let mut id = KeyHash::of(text).to_string();
    id.truncate(32);
    id.into()
}

/// How the page shows a value. It has only the first digits of hashes and IDs, and
/// the beginning of a long input.
fn shown(value: &Value) -> String {
    let text = match value {
        Value::Integer(number) => return number.to_string(),
        Value::String(text) => text,
    };
    let digits = text.trim_end_matches(|letter: char| letter.is_ascii_hexdigit());
    let length = match text.len() - digits.len() {
        32.. => digits.len() + 8,
        _ if text.len() > LONGEST_SHOWN => 24,
        _ => return text.clone(),
    };
    format!("{}…", text.get(..length).unwrap())
}

/// Everything that `acme` has at 13:05 on 31 December 2026, and what the servers
/// and the operator have stored by then.
struct Sample {
    store: Arc<MemoryStore>,
    storage: ScheduleStorage,
}

impl Sample {
    async fn create(&self, schedule_name: &str, request: Request, first: FirstRun, now: Timestamp) {
        let token = Some("7f3a".to_owned().try_into().unwrap());
        let id = id(schedule_name);
        let (tenant, schedule_name) = (name("acme"), name(schedule_name));
        let schedule = Schedule::new(tenant, schedule_name, request, token, id, &first, now);
        self.storage.create(&schedule, now).await.unwrap();
    }

    async fn get(&self, schedule_name: &str) -> StoredSchedule {
        let (tenant, schedule_name) = (name("acme"), name(schedule_name));
        let found = self
            .storage
            .get(&tenant, &schedule_name, at("2026-12-01T00:00:00Z"));
        found.await.unwrap().unwrap()
    }

    /// One attempt, which starts at `start` and ends at `end`.
    async fn attempt(
        &self,
        schedule_name: &str,
        start: Timestamp,
        outcome: Transition,
        end: Timestamp,
    ) {
        let claim = Transition::Claim(Claim {
            until: start.plus(Duration::from_secs(30)),
            claim_id: id("claim"),
            was_paused: false,
        });
        let is_retry = matches!(outcome, Transition::Fail { .. });
        let found = self.get(schedule_name).await;
        let claimed = found.schedule.apply(claim, start).unwrap();
        let claimed = self.storage.update(&found, claimed.progress).await.unwrap();
        let ended = claimed.schedule.apply(outcome, end).unwrap().progress;
        let written = if is_retry {
            self.storage
                .update_and_move(&claimed, ended, OTHER_SHARD)
                .await
        } else {
            self.storage.update(&claimed, ended).await
        };
        written.unwrap();
    }

    /// All items except the schedules.
    async fn the_rest(&self) -> Vec<StoredItem> {
        let key_part = ApiKeyStorage::part_of(&KeyHash::of("the key of acme"));
        let mut items = Vec::new();
        for partition in [
            "input~acme~invoice-9".to_owned(),
            "servers".to_owned(),
            format!("api-keys~{key_part:x}"),
            "targets~acme".to_owned(),
            "hosts".to_owned(),
            "failure-messages~acme".to_owned(),
        ] {
            items.extend(self.items(partition).await);
        }
        items
    }

    async fn items(&self, partition: String) -> Vec<StoredItem> {
        let query = PartitionQuery {
            partition,
            limit: 100,
            cursor: None,
        };
        self.store.query(&query).await.unwrap().items
    }
}

fn request(timing: Timing, zone: Zone, url: &str, input: &str) -> Request {
    Request {
        timing,
        zone,
        target: Target {
            url: url.parse().unwrap(),
            input: input.to_owned(),
        },
        retry: RetryPolicy {
            max_retries: 10,
            max_age_seconds: 3600,
        },
    }
}

/// One event at `time`.
fn once(time: Timestamp, url: &str, input: &str) -> (Request, FirstRun) {
    let window = Window::new(time, Duration::ZERO).unwrap();
    let first = FirstRun {
        fire_at: time,
        delay: Duration::ZERO,
        time: None,
    };
    (request(Timing::Once(window), Zone::UTC, url, input), first)
}

async fn sample() -> Sample {
    let store = Arc::new(MemoryStore::new(table_schema("sample")).with_clock(|| UNIX_EPOCH));
    let sample = Sample {
        storage: ScheduleStorage::new(store.clone(), RETENTION),
        store,
    };

    let recurrence = Recurrence {
        rule: "cron(0 9 ? * MON-FRI *)".to_owned().try_into().unwrap(),
        start: None,
        end: None,
        window_minutes: 15,
    };
    let created_at = at("2026-12-14T10:12:07.318Z");
    let berlin = zone("Europe/Berlin");
    let first = recurrence.first_run(created_at, &berlin, 0.28).unwrap();
    let url = "https://reports.example/daily";
    let daily = request(
        Timing::Recurring(recurrence),
        berlin,
        url,
        r#"{"report":"sales"}"#,
    );
    sample
        .create("daily-report", daily, first, created_at)
        .await;
    loop {
        let due_at = sample.get("daily-report").await.schedule.progress.due_at();
        let due_at = due_at.unwrap();
        if due_at > at("2026-12-31T13:05:00Z") {
            break;
        }
        let (start, end) = (Duration::from_millis(3), Duration::from_millis(187));
        let (start, end) = (due_at.plus(start), due_at.plus(end));
        sample
            .attempt("daily-report", start, Transition::Accept, end)
            .await;
    }

    let created_at = at("2026-12-31T12:50:00Z");
    let time = at("2026-12-31T13:00:00Z");
    let (reminder, first) = once(time, "https://shop.example/hooks/remind", r#"{"order":17}"#);
    sample
        .create("reminder-17", reminder, first, created_at)
        .await;
    let failed = Transition::Fail {
        error: "the target answered with status 503".to_owned(),
        retry_at: at("2026-12-31T13:00:00.871Z"),
    };
    let (start, end) = (
        at("2026-12-31T13:00:00.004Z"),
        at("2026-12-31T13:00:00.214Z"),
    );
    sample.attempt("reminder-17", start, failed, end).await;
    let (start, end) = (
        at("2026-12-31T13:00:00.875Z"),
        at("2026-12-31T13:00:01.082Z"),
    );
    sample
        .attempt("reminder-17", start, Transition::Accept, end)
        .await;

    let input = format!(
        r#"{{"invoice":9,"lines":[{}]}}"#,
        r#""one hour","#.repeat(500)
    );
    let created_at = at("2026-12-31T12:30:00Z");
    let (invoice, first) = once(
        at("2026-12-31T12:40:00Z"),
        "https://partner.example/invoices",
        &input,
    );
    sample.create("invoice-9", invoice, first, created_at).await;
    let rejected = Transition::Reject {
        error: "the target answered with status 410".to_owned(),
    };
    let (start, end) = (
        at("2026-12-31T12:40:00.006Z"),
        at("2026-12-31T12:40:00.131Z"),
    );
    sample.attempt("invoice-9", start, rejected, end).await;
    sample
}

/// Stores what the servers, the operator and the tenant's targets have.
async fn store_the_rest(sample: &Sample, shard: u32) {
    let server: ServerId = id("server");
    let leases = LeaseStorage::new(sample.store.clone());
    let lease = Lease {
        owner: server.clone(),
        until: at("2026-12-31T13:05:11.402Z"),
    };
    leases.put_shard(shard, &lease, None).await.unwrap();
    let presence = Presence {
        since: at("2026-12-31T06:00:02.115Z"),
        until: at("2026-12-31T13:05:11.402Z"),
    };
    leases.put_server(&server, &presence, None).await.unwrap();

    let keys = ApiKeyStorage::new(sample.store.clone());
    let key = ApiKey {
        hash: KeyHash::of("the key of acme"),
        tenant: name("acme"),
        created_at: at("2026-12-14T09:58:40Z"),
    };
    keys.add(&key).await.unwrap();

    let targets = TargetStorage::new(sample.store.clone());
    let pending = Registration::Pending {
        code_hash: KeyHash::of("the code").to_string(),
        expires_at: at("2026-12-31T13:52:19Z"),
    };
    for (url, created_at, state) in [
        (
            "https://shop.example/hooks",
            "2026-12-14T10:03:55Z",
            Registration::Confirmed,
        ),
        ("https://new.example/", "2026-12-31T12:52:19Z", pending),
    ] {
        let target = RegisteredTarget {
            url: url.parse().unwrap(),
            created_at: at(created_at),
            state,
        };
        let stored = targets.put_unless_confirmed(&name("acme"), &target).await;
        stored.unwrap();
    }

    let rules = HostRuleStorage::new(sample.store.clone());
    let rule = HostRule {
        host: "spam.example".try_into().unwrap(),
        access: HostAccess::Blocked,
        created_at: at("2026-12-20T16:20:00Z"),
    };
    rules.put(&rule).await.unwrap();

    let settings = MessageSettingStorage::new(sample.store.clone());
    let setting = MessageSetting {
        url: "https://shop.example/hooks/failures".parse().unwrap(),
        created_at: at("2026-12-14T10:08:30Z"),
        progress: MessageProgress {
            // The first check found nothing. Then an invoice failed, and the tenant could
            // not be told.
            told_until: at("2026-12-14T10:10:01Z"),
            due_at: Some(at("2026-12-31T13:13:10Z")),
            needed_at: at("2026-12-31T12:41:30Z"),
            refusals: 5,
            last_accepted_at: None,
            last_error: Some("the target answered with status 503".to_owned()),
        },
    };
    let acme = name("acme");
    let put = settings.put(&acme, setting, None, shard);
    put.await.unwrap();
}

/// The key of an item, and its attributes with their values.
fn row(item: &StoredItem) -> Vec<String> {
    let attributes = item.attributes.iter();
    let attributes = attributes.flat_map(|(name, value)| [name.clone(), shown(value)]);
    let key = [&item.key.partition, &item.key.sort];
    let key = key.map(|part| shown(&part.as_str().into()));
    key.into_iter().chain(attributes).collect()
}

/// Every entry of the four indexes, and what it is found by.
async fn index_rows(sample: &Sample, shards: &[u32]) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    for index in table_schema("sample").indexes {
        let partitions: Vec<Value> = match index.name.as_str() {
            DUE_INDEX => shards
                .iter()
                .map(|shard| i64::from(*shard).into())
                .collect(),
            _ => vec!["acme".into()],
        };
        for partition in partitions {
            let query = IndexQuery {
                index: index.name.clone(),
                partition: partition.clone(),
                up_to: kv::MAX_INTEGER.into(),
                limit: 100,
                cursor: None,
            };
            for entry in sample.store.query_index(&query).await.unwrap().entries {
                let start = [&partition, &entry.sort, &entry.key.partition.into()].map(shown);
                let included = entry.included.values().map(shown);
                let row = [index.name.clone()]
                    .into_iter()
                    .chain(start)
                    .chain(included);
                rows.push(row.collect());
            }
        }
    }
    rows
}

#[tokio::test]
async fn the_architecture_shows_items_as_they_are_stored() {
    let sample = sample().await;
    let mut schedules = Vec::new();
    for schedule_name in ["daily-report", "reminder-17", "invoice-9"] {
        schedules.extend(sample.items(format!("schedule~acme~{schedule_name}")).await);
    }
    let shard_of = |item: &StoredItem| item.attributes[attribute::DUE_SHARD].as_integer().unwrap();
    let shards: Vec<_> = schedules.iter().map(|item| shard_of(item) as u32).collect();
    store_the_rest(&sample, shards[0]).await;

    // One row for each attribute, with the values that the three schedules have.
    let mut expected = vec![
        schedules
            .iter()
            .map(|item| item.key.partition.clone())
            .collect::<Vec<_>>(),
        schedules.iter().map(|item| item.key.sort.clone()).collect(),
    ];
    expected[0].insert(0, "_pk".to_owned());
    expected[1].insert(0, "_sk".to_owned());
    let names = schedules.iter().flat_map(|item| item.attributes.keys());
    for attribute in names.collect::<BTreeSet<_>>() {
        if [attribute::SCHEDULE, attribute::PROGRESS].contains(&attribute.as_str()) {
            continue;
        }
        let values = schedules
            .iter()
            .filter_map(|item| item.attributes.get(attribute));
        let values = values.map(shown);
        expected.push([attribute.clone()].into_iter().chain(values).collect());
    }
    expected.extend(sample.the_rest().await.iter().map(row));
    expected.extend(index_rows(&sample, &shards).await);

    let page = page("architecture.html");
    let part = page.split_once("id=\"sample\"").unwrap().1;
    let part = part.split_once("<h2").unwrap().0;
    let rows = texts(part, "<tr>", "</tr>").into_iter();
    let mut found: Vec<_> = rows.map(|row| texts(&row, "<code>", "</code>")).collect();
    // The store makes the versions, so they are not the same every time.
    found.retain(|row| row.first().is_some_and(|first| first != "_version"));
    expected.sort();
    found.sort();
    assert_eq!(found, expected);

    let json = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
    let found = texts(part, "<pre>", "</pre>");
    let stored = [attribute::SCHEDULE, attribute::PROGRESS];
    let stored = stored.map(|name| schedules[0].attributes[name].as_str().unwrap());
    assert_eq!(found.len(), stored.len());
    for (found, stored) in found.iter().zip(stored) {
        assert_eq!(json(found), json(stored));
    }
}

/// The start of `table.rs` is where people look up what is in the table, so it has to
/// list every attribute that an item of each kind can have, and no others.
#[tokio::test]
async fn the_table_is_described_as_it_is() {
    let sample = sample().await;
    store_the_rest(&sample, 0).await;
    let mut items = sample.the_rest().await;
    for schedule_name in ["daily-report", "reminder-17", "invoice-9"] {
        items.extend(sample.items(format!("schedule~acme~{schedule_name}")).await);
    }

    // The cells of a row are the kind, the partition key, the sort key and the attributes.
    let rows = texts(include_str!("table.rs"), "//! | ", " |\n").into_iter();
    let rows = rows.filter(|row| row.contains('`'));
    let mut described = 0;
    for row in rows {
        let [_, partition, sort, attributes] = row.split(" | ").collect::<Vec<_>>()[..] else {
            panic!("a row has four cells: {row}");
        };
        let start_of = |cell: &str| {
            let text = cell.trim_start_matches('`');
            text.split(['~', '<', '`']).next().unwrap().to_owned()
        };
        // Leases and servers have the same partition key.
        let sort = (start_of(partition) == "servers").then_some(start_of(sort));
        let of_kind = items.iter().filter(|item| {
            start_of(&item.key.partition) == start_of(partition)
                && sort.iter().all(|start| item.key.sort.starts_with(start))
        });
        let stored: BTreeSet<_> = of_kind.flat_map(|item| item.attributes.keys()).collect();
        let attributes = attributes
            .split(", ")
            .map(|name| name.trim_matches('`').to_owned());
        let attributes: BTreeSet<_> = attributes.collect();
        assert_eq!(attributes.iter().collect::<BTreeSet<_>>(), stored, "{row}");
        described += 1;
    }
    assert_eq!(described, 8);
}
