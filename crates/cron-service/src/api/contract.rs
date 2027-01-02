//! Compares `api.html` with what the API does. The page tells callers what each
//! call takes, returns, costs and fails with, so that they can build on it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use axum::http::{Method, StatusCode};
use serde_json::{Value, json};

use super::test_server::{Answer, NOON, TestServer};
use super::{INPUT_PER_REQUEST, MAX_BODY_BYTES, READS_PER_REQUEST, Settings, admin};
use crate::dispatcher;
use crate::domain::{CheckOutcome, Claim, KeyHash, RegisteredTarget, Registration, Transition};
use crate::storage::{MessageSettingStorage, ScheduleStorage, TargetStorage};
use crate::targets::MAX_TARGETS;
use crate::test_support::{name, page, texts};

/// What one call did, for each time that it was made.
#[derive(Default)]
pub struct Seen {
    /// Reads and writes of the first call that succeeded.
    cost: Option<(u64, u64)>,
    answer: Value,
    /// By status code, the reasons of the errors.
    pub answers: BTreeMap<u16, BTreeSet<String>>,
}

impl Seen {
    fn reasons(&self) -> BTreeSet<String> {
        self.answers.values().flatten().cloned().collect()
    }
}

struct Calls {
    server: TestServer,
    /// By method and path, as the routes name them.
    seen: BTreeMap<String, Seen>,
}

impl Calls {
    /// Makes the call `route` at `path`.
    async fn call(&mut self, route: &str, path: &str, body: Value) {
        let method: Method = route.split(' ').next().unwrap().parse().unwrap();
        let key = if path.starts_with("/admin") {
            "admin"
        } else {
            "acme"
        };
        let body = match body {
            Value::Null => String::new(),
            body => body.to_string(),
        };
        let answer = self.server.call(method, path, key, body.into_bytes()).await;
        // Some answers are texts, and some are empty.
        let body: Value = serde_json::from_slice(&answer.body).unwrap_or_default();
        let seen = self.seen.entry(route.to_owned()).or_default();
        let reasons = seen.answers.entry(answer.status.as_u16()).or_default();
        if !answer.status.is_success() {
            let reason = body["Reason"].as_str().unwrap().to_owned();
            reasons.insert(reason);
        } else if seen.cost.is_none() {
            seen.cost = Some((answer.reads, answer.writes));
            seen.answer = body;
        }
    }

    /// Changes a schedule as a server does that delivers its event.
    async fn deliver(&self, schedule_name: &str, transitions: &[Transition]) {
        let store = self.server.store.clone();
        let storage = ScheduleStorage::new(store, Duration::from_secs(1000));
        let (tenant, schedule_name) = (name("acme"), name(schedule_name));
        // Events fire within the first half of their minute.
        let now = NOON.plus(HOUR).plus(Duration::from_secs(30));
        for transition in transitions {
            let found = storage.get(&tenant, &schedule_name, now).await;
            let found = found.unwrap().unwrap();
            let next = found.schedule.apply(transition.clone(), now).unwrap();
            storage.update(&found, next.progress).await.unwrap();
        }
    }
}

const HOUR: Duration = Duration::from_secs(60 * 60);

fn schedule(time: &str, url: &str) -> Value {
    json!({
        "ScheduleExpression": format!("at(2027-01-04T{time}:00)"),
        "FlexibleTimeWindow": { "Mode": "OFF" },
        "Target": { "Url": url, "Input": "{}" },
    })
}

const HOOK: &str = "https://shop.example/hook";
const PRIVATE: &str = "https://127.0.0.1/";

/// Makes every call in every way that ends differently for the caller.
pub async fn seen() -> BTreeMap<String, Seen> {
    let mut calls = Calls {
        server: TestServer::start().await,
        seen: BTreeMap::new(),
    };

    let register = "POST /targets";
    let target = json!({ "Url": "https://shop.example/" });
    calls.call(register, "/targets", target.clone()).await;
    let message = calls.server.client.last().body;
    let message: Value = serde_json::from_str(&message).unwrap();
    let confirm = "POST /targets/confirm";
    for (url, code) in [
        (&target["Url"], json!("wrong")),
        (&json!(PRIVATE), json!("any")),
        (&target["Url"], message["Code"].clone()),
    ] {
        let body = json!({ "Url": url, "Code": code });
        calls.call(confirm, "/targets/confirm", body).await;
    }
    calls
        .call(register, "/targets", json!({ "Url": PRIVATE }))
        .await;
    *calls.server.client.status.lock().unwrap() = StatusCode::NOT_FOUND;
    let other = json!({ "Url": "https://other.example/" });
    calls.call(register, "/targets", other).await;
    calls.call("GET /targets", "/targets", Value::Null).await;
    let secrets = "GET /signing-secrets";
    for url in [HOOK, PRIVATE] {
        let path = format!("/signing-secrets?Url={url}");
        calls.call(secrets, &path, Value::Null).await;
    }

    let messages = "PUT /failure-messages";
    for url in [PRIVATE, "https://unknown.example/", HOOK] {
        let body = json!({ "Url": url });
        calls.call(messages, "/failure-messages", body).await;
    }
    // One message has been accepted and the next one has not.
    let outcomes = [
        CheckOutcome::Accepted,
        CheckOutcome::NotAccepted {
            error: "status 503".to_owned(),
        },
    ];
    let settings = MessageSettingStorage::new(calls.server.store.clone());
    for outcome in outcomes {
        let tenant = name("acme");
        let stored = settings.get(&tenant).await.unwrap().unwrap();
        let after = stored.setting.after_check(NOON, &outcome, NOON);
        let put = settings.put(&tenant, after, Some(&stored), 1);
        put.await.unwrap();
    }
    for method in ["GET", "DELETE", "GET"] {
        let call = format!("{method} /failure-messages");
        calls.call(&call, "/failure-messages", Value::Null).await;
    }

    let create = "POST /schedules/{name}";
    for schedule_name in ["waits", "delivering", "delivered"] {
        let mut body = schedule("13:00", HOOK);
        body["ClientToken"] = json!("token");
        let path = format!("/schedules/{schedule_name}");
        calls.call(create, &path, body).await;
    }
    let claim = Transition::Claim(Claim {
        until: NOON.plus(HOUR + Duration::from_secs(30)),
        claim_id: "claim".to_owned().into(),
        was_paused: false,
    });
    calls
        .deliver("delivering", std::slice::from_ref(&claim))
        .await;
    calls
        .deliver("delivered", &[claim, Transition::Accept])
        .await;
    let mut other = schedule("14:00", HOOK);
    calls.call(create, "/schedules/waits", other.clone()).await;
    other["ClientToken"] = json!("token");
    calls.call(create, "/schedules/waits", other).await;
    let update = "PUT /schedules/{name}";
    for (route, path) in [(create, "/schedules/new"), (update, "/schedules/waits")] {
        for body in [
            schedule("11:00", HOOK),
            schedule("13:00", PRIVATE),
            schedule("13:00", "https://unknown.example/"),
        ] {
            calls.call(route, path, body).await;
        }
    }
    let (get, cancel) = ("GET /schedules/{name}", "DELETE /schedules/{name}");
    for schedule_name in ["missing", "delivering", "delivered", "waits"] {
        let path = format!("/schedules/{schedule_name}");
        calls.call(update, &path, schedule("15:00", HOOK)).await;
        calls.call(get, &path, Value::Null).await;
        calls.call(cancel, &path, Value::Null).await;
    }
    let mut frequent = schedule("13:00", HOOK);
    frequent["ScheduleExpression"] = json!("rate(1 minute)");
    for path in ["/schedules/more", "/schedules/too-many"] {
        calls.call(create, path, frequent.clone()).await;
    }
    let seldom = "/schedules/seldom";
    calls.call(create, seldom, schedule("13:00", HOOK)).await;
    calls.call(update, seldom, frequent).await;
    calls
        .call("GET /schedules", "/schedules", Value::Null)
        .await;

    let acme = name("acme");
    let targets = TargetStorage::new(calls.server.store.clone());
    for number in 0..100 {
        let target = RegisteredTarget {
            url: format!("https://shop.example/{number}").parse().unwrap(),
            created_at: NOON,
            state: Registration::Confirmed,
        };
        let stored = targets.put_unless_confirmed(&acme, &target).await;
        stored.unwrap();
    }
    let one_more = json!({ "Url": "https://more.example/" });
    calls.call(register, "/targets", one_more).await;
    let path = "/targets?Url=https://shop.example/";
    calls.call("DELETE /targets", path, Value::Null).await;

    let path = format!("/admin/keys/{}", KeyHash::of("a new key"));
    let route = |method: &str| format!("{method} /admin/keys/{{sha256}}");
    for tenant in ["acme", "globex"] {
        let body = json!({ "Tenant": tenant });
        calls.call(&route("PUT"), &path, body).await;
    }
    for method in ["GET", "DELETE", "GET"] {
        calls.call(&route(method), &path, Value::Null).await;
    }
    let path = "/admin/hosts/spam.example";
    let block = json!({ "Access": "BLOCKED" });
    calls.call("PUT /admin/hosts/{host}", path, block).await;
    calls
        .call("GET /admin/hosts", "/admin/hosts", Value::Null)
        .await;
    calls
        .call("DELETE /admin/hosts/{host}", path, Value::Null)
        .await;
    for method in ["GET", "DELETE"] {
        let route = format!("{method} /admin/tenants/{{tenant}}/schedules");
        calls
            .call(&route, "/admin/tenants/acme/schedules", Value::Null)
            .await;
        // The tenant has to lose its key before its schedules can be stopped.
        let key = format!("/admin/keys/{}", KeyHash::of("acme"));
        if method == "DELETE" {
            calls
                .call("DELETE /admin/keys/{sha256}", &key, Value::Null)
                .await;
            calls
                .call(&route, "/admin/tenants/acme/schedules", Value::Null)
                .await;
        }
    }
    for path in ["/health", "/metrics"] {
        calls.call(&format!("GET {path}"), path, Value::Null).await;
    }
    calls.seen
}

/// The rows of the tables in a part of a page, as a reader sees their cells.
pub fn rows(html: &str) -> Vec<Vec<String>> {
    let cells = |row: &String| {
        let cells = texts(row, "<td", "</td>").into_iter();
        cells
            .map(|cell| without_tags(&format!("<td{cell}")))
            .collect()
    };
    let rows: Vec<Vec<String>> = texts(html, "<tr>", "</tr>").iter().map(cells).collect();
    rows.into_iter().filter(|row| !row.is_empty()).collect()
}

pub fn without_tags(html: &str) -> String {
    let parts = html.split('<').skip(1);
    parts.map(|part| part.split_once('>').unwrap().1).collect()
}

/// The names in a list of them.
fn names_in(text: &str) -> BTreeSet<String> {
    let words = text.split(", ").filter(|word| !word.is_empty());
    words.map(str::to_owned).collect()
}

/// The part of the page from `start` to the next heading of a part.
pub fn part(page: &str, start: &str) -> String {
    let rest = page.split_once(start).unwrap().1;
    rest.split_once("<h2")
        .map_or(rest, |(part, _)| part)
        .to_owned()
}

/// A table that is marked with what its rows are about.
pub fn table_of(page: &str, fields: &str) -> Vec<Vec<String>> {
    let rest = page
        .split_once(&format!("data-fields=\"{fields}\""))
        .unwrap()
        .1;
    rows(rest.split_once("</table>").unwrap().0)
}

/// By method and path, the row of each call.
fn calls_on(page: &str) -> BTreeMap<String, Vec<String>> {
    let tables = texts(page, "class=\"calls\"", "</table>");
    let rows = tables.iter().flat_map(|table| rows(table));
    rows.map(|row| (row[0].clone(), row)).collect()
}

#[tokio::test(start_paused = true)]
async fn the_page_has_every_call() {
    let api = page("api.html");
    let described: BTreeSet<String> = calls_on(&api).into_keys().collect();
    let paths: BTreeSet<&str> = described
        .iter()
        .map(|call| call.split_once(' ').unwrap().1)
        .collect();
    // The router does not say which paths it has, but its source does.
    let routes = include_str!("mod.rs").split(".route(").skip(1);
    let routes: BTreeSet<&str> = routes
        .map(|route| route.split('"').nth(1).unwrap())
        .collect();
    assert_eq!(paths, routes);

    let server = TestServer::start().await;
    let mut accepted = BTreeSet::new();
    for path in routes {
        let key = if path.starts_with("/admin") {
            "admin"
        } else {
            "acme"
        };
        for method in ["GET", "POST", "PUT", "PATCH", "DELETE"] {
            let url = path.replace(['{', '}'], "");
            let answer = server.call(method.parse().unwrap(), &url, key, Vec::new());
            if answer.await.status != StatusCode::METHOD_NOT_ALLOWED {
                accepted.insert(format!("{method} {path}"));
            }
        }
    }
    assert_eq!(described, accepted);
}

#[tokio::test(start_paused = true)]
async fn the_page_says_what_each_call_costs_and_how_it_can_fail() {
    let api = page("api.html");
    let described = calls_on(&api);
    let any: BTreeSet<String> = rows(&part(&api, "id=\"any-error\""))
        .into_iter()
        .map(|row| row[0].clone())
        .collect();
    let mut all = any.clone();
    let calls = seen().await;
    assert_eq!(
        calls.keys().collect::<Vec<_>>(),
        described.keys().collect::<Vec<_>>()
    );
    for (call, seen) in &calls {
        let row = &described[call];
        let own = names_in(&row[5]);
        assert_eq!(own, &seen.reasons() - &any, "{call}");
        all.extend(own);
        let results = seen.answer["Schedules"].as_array().map_or(0, Vec::len) as u64;
        let (reads, writes) = seen.cost.unwrap();
        for (described, made) in [(&row[2], reads), (&row[3], writes)] {
            match described.strip_prefix("up to ") {
                Some(most) => assert!(made > 0 && made <= most.parse().unwrap(), "{call}"),
                None if described == "1 + 1 for each result" => assert_eq!(made, 1 + results),
                None => assert_eq!(*described, made.to_string(), "{call}"),
            }
        }
    }
    // The README says what each reason means.
    let readme = page("README.md");
    let table = readme.split_once("| Reason | Status |").unwrap().1;
    let table = table.split_once("\n\n").unwrap().0;
    let explained = texts(table, "\n| `", "`").into_iter().collect();
    assert_eq!(all, explained);
}

#[tokio::test(start_paused = true)]
async fn the_page_has_every_field() {
    let api = page("api.html");
    let names = |fields: &str| -> BTreeSet<String> {
        table_of(&api, fields)
            .into_iter()
            .map(|row| row[0].clone())
            .collect()
    };
    // An error about an unknown field names those that there are.
    let server = TestServer::start().await;
    let mut accepted = BTreeSet::new();
    let whole = schedule("13:00", HOOK);
    for object in ["", "/FlexibleTimeWindow", "/Target", "/Target/RetryPolicy"] {
        let mut body = whole.clone();
        body["Target"]["RetryPolicy"] = json!({});
        body.pointer_mut(object).unwrap()["Unknown"] = json!(1);
        let body = body.to_string().into_bytes();
        let answer = server
            .call(Method::POST, "/schedules/a", "acme", body)
            .await;
        let known = known_fields(&answer);
        let prefix = object.trim_start_matches('/').replace('/', ".");
        for field in known {
            accepted.insert(if prefix.is_empty() {
                field
            } else {
                format!("{prefix}.{field}")
            });
        }
    }
    // The page has rows for what is inside of these.
    for object in ["FlexibleTimeWindow", "Target", "Target.RetryPolicy"] {
        assert!(accepted.remove(object), "{object}");
    }
    assert_eq!(names("request"), accepted);
    let answer = server.call(Method::GET, "/schedules?Unknown=1", "acme", Vec::new());
    assert_eq!(names("list"), known_fields(&answer.await));

    let calls = seen().await;
    let listed = &calls["GET /targets"].answer["Targets"];
    assert_eq!(names("target"), fields_of(listed.as_array().unwrap()));
    let setting = calls["GET /failure-messages"].answer.clone();
    assert_eq!(names("failure-messages"), fields_of(&[setting]));
    let schedules = schedules_in_every_state().await;
    assert_eq!(names("schedule"), fields_of(&schedules));
    let rows = table_of(&api, "schedule");
    for object in ["LastRun", "LastFailure"] {
        let shown = schedules.iter().filter_map(|schedule| schedule.get(object));
        let fields = fields_of(&shown.cloned().collect::<Vec<_>>());
        let described = rows.iter().find(|row| row[0] == object).unwrap();
        assert!(!fields.is_empty());
        for field in fields {
            assert!(described[1].contains(&field), "{field}");
        }
    }
}

/// The names in an error about an unknown one.
fn known_fields(answer: &Answer) -> BTreeSet<String> {
    let error: Value = serde_json::from_slice(&answer.body).unwrap();
    let message = error["Message"].as_str().unwrap();
    let known = message.split_once("expected").unwrap().1;
    let names = known.split('`').skip(1).step_by(2);
    names.map(str::to_owned).collect()
}

pub fn fields_of(objects: &[Value]) -> BTreeSet<String> {
    let fields = objects
        .iter()
        .flat_map(|object| object.as_object().unwrap().keys());
    fields.cloned().collect()
}

/// How a recurring schedule is shown before its first run, between two attempts,
/// after a failed run and after it has been canceled.
async fn schedules_in_every_state() -> Vec<Value> {
    let mut calls = Calls {
        server: TestServer::start().await,
        seen: BTreeMap::new(),
    };
    let target = RegisteredTarget {
        url: HOOK.parse().unwrap(),
        created_at: NOON,
        state: Registration::Confirmed,
    };
    let targets = TargetStorage::new(calls.server.store.clone());
    let stored = targets.put_unless_confirmed(&name("acme"), &target).await;
    stored.unwrap();
    let mut body = schedule("13:00", HOOK);
    body["ScheduleExpression"] = json!("rate(1 hour)");
    body["StartDate"] = json!("2027-01-04T13:00:00");
    body["EndDate"] = json!("2027-01-05T13:00:00");
    calls.call("POST", "/schedules/a", body).await;
    let mut shown = vec![calls.seen["POST"].answer.clone()];
    let now = NOON.plus(HOUR);
    let claim = Transition::Claim(Claim {
        until: now.plus(Duration::from_secs(30)),
        claim_id: "claim".to_owned().into(),
        was_paused: false,
    });
    let error = "refused".to_owned();
    let retry_at = now;
    let fail = Transition::Fail {
        error: error.clone(),
        retry_at,
    };
    let reject = Transition::Reject { error };
    for (state, transitions) in [
        ("between attempts", [claim.clone(), fail]),
        ("after a run", [claim, reject]),
    ] {
        calls.deliver("a", &transitions).await;
        calls
            .call(&format!("GET {state}"), "/schedules/a", Value::Null)
            .await;
    }
    calls.call("DELETE", "/schedules/a", Value::Null).await;
    shown.extend(calls.seen.into_values().map(|seen| seen.answer));
    shown
}

#[tokio::test(start_paused = true)]
async fn the_page_has_the_limits() {
    let api = page("api.html");
    let text = |fields: &str, name: &str| {
        let rows = table_of(&api, fields);
        let row = rows.into_iter().find(|row| row[0] == name);
        row.unwrap().join(" ")
    };
    let server = TestServer::start().await;
    let status_of = async |body: Value| {
        let body = body.to_string().into_bytes();
        let answer = server
            .call(Method::POST, "/schedules/a", "acme", body)
            .await;
        let error: Value = serde_json::from_slice(&answer.body).unwrap();
        // What passes the checks of the form is refused for its target.
        error["Reason"] == "TARGET_NOT_REGISTERED"
    };
    let long_url = |length: usize| json!(format!("{HOOK}{}", "a".repeat(length - HOOK.len())));
    let text_of = |length: usize| json!("a".repeat(length));
    for (field, limits, smallest, largest, too_large) in [
        (
            "Target.Url",
            "at most 2,048 characters",
            json!(HOOK),
            long_url(2048),
            long_url(2049),
        ),
        (
            "Target.Input",
            "at most 64 KB",
            json!(""),
            text_of(64 << 10),
            text_of((64 << 10) + 1),
        ),
        (
            "ClientToken",
            "1 to 64 letters",
            text_of(1),
            text_of(64),
            text_of(65),
        ),
        (
            "Target.RetryPolicy.MaximumRetryAttempts",
            "from 0 to 20",
            json!(0),
            json!(20),
            json!(21),
        ),
        (
            "Target.RetryPolicy.MaximumEventAgeInSeconds",
            "from 60 to 86400",
            json!(60),
            json!(86400),
            json!(86401),
        ),
        (
            "FlexibleTimeWindow.MaximumWindowInMinutes",
            "from 1 to 1440",
            json!(1),
            json!(1440),
            json!(1441),
        ),
    ] {
        assert!(text("request", field).contains(limits), "{field}");
        let body = |value: Value| {
            let mut body = schedule("13:00", HOOK);
            body["Target"]["RetryPolicy"] = json!({});
            body["FlexibleTimeWindow"] = json!({ "Mode": "FLEXIBLE", "MaximumWindowInMinutes": 5 });
            let (object, last) = field.rsplit_once('.').unwrap_or(("", field));
            let object = match object {
                "" => String::new(),
                object => format!("/{}", object.replace('.', "/")),
            };
            body.pointer_mut(&object).unwrap()[last] = value;
            body
        };
        assert!(status_of(body(smallest)).await, "{field}");
        assert!(status_of(body(largest)).await, "{field}");
        assert!(!status_of(body(too_large)).await, "{field}");
    }

    assert!(text("list", "MaxResults").contains("from 1 to 100"));
    for (results, status) in [
        (1, StatusCode::OK),
        (100, StatusCode::OK),
        (101, StatusCode::BAD_REQUEST),
    ] {
        let path = format!("/schedules?MaxResults={results}");
        let answer = server.call(Method::GET, &path, "acme", Vec::new()).await;
        assert_eq!(answer.status, status);
    }

    let defaults = &schedules_in_every_state().await[0];
    let retry = &defaults["Target"]["RetryPolicy"];
    for (field, default) in [
        (
            "ScheduleExpressionTimezone",
            &defaults["ScheduleExpressionTimezone"],
        ),
        (
            "Target.RetryPolicy.MaximumRetryAttempts",
            &retry["MaximumRetryAttempts"],
        ),
        (
            "Target.RetryPolicy.MaximumEventAgeInSeconds",
            &retry["MaximumEventAgeInSeconds"],
        ),
    ] {
        let default = default.to_string().replace('"', "");
        assert!(
            text("request", field).contains(&format!("{field} {default} ")),
            "{field}"
        );
    }

    let (settings, dispatcher) = (Settings::default(), dispatcher::Settings::default());
    let with_commas = |number: usize| match number {
        1000.. => format!("{},{:03}", number / 1000, number % 1000),
        _ => number.to_string(),
    };
    for sentence in [
        format!(
            "Each server takes {} requests per second from a tenant, or {} at once after a pause, \
             and has at most {} of them in progress.",
            settings.requests_per_second,
            settings.burst,
            settings.max_concurrent_requests_per_tenant,
        ),
        format!(
            "After {} seconds, a call gets",
            settings.request_timeout.as_secs()
        ),
        format!(
            "The server has {} requests in",
            settings.max_concurrent_requests
        ),
        format!(
            "One JSON object in UTF-8, of at most {} KB.",
            MAX_BODY_BYTES >> 10
        ),
        format!("a body has at most {} KB.", admin::MAX_BODY_BYTES >> 10),
        format!("1 for every {} KB of", INPUT_PER_REQUEST >> 10),
        format!("1 for every {READS_PER_REQUEST} results"),
    ] {
        assert!(api.contains(&sentence), "{sentence}");
    }
    let limits: Vec<String> = rows(&part(&api, "id=\"tenant\""))
        .into_iter()
        .map(|row| row[1].clone())
        .collect();
    assert_eq!(
        limits,
        [
            format!("about {}", with_commas(settings.max_runs_per_day)),
            format!("about {}", with_commas(settings.max_stored_schedules)),
            "64 KB".to_owned(),
            MAX_TARGETS.to_string(),
            settings.requests_per_second.to_string(),
            settings.max_concurrent_requests_per_tenant.to_string(),
            dispatcher.delivery_slots_per_tenant.to_string(),
            dispatcher.delivery_slots_per_target.to_string(),
        ]
    );
}
