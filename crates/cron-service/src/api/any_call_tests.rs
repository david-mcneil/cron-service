//! Makes calls that no reasonable client would make, and checks what has to hold for
//! all of them.

use axum::http::{Method, StatusCode};
use proptest::prelude::*;
use proptest::sample::{Index, select};
use serde_json::{Value, json};

use super::test_server::{Answer, TestServer};

/// More than any answer without the input of a schedule needs.
const LONGEST_ERROR: usize = 4000;

/// A list of 100 schedules, which is the most that one call can ask for, or a call
/// that stops as many.
const MOST_READS: u64 = 110;
const MOST_WRITES: u64 = 3;

#[derive(Debug, Clone)]
struct Call {
    method: Method,
    path: String,
    key: &'static str,
    body: Vec<u8>,
}

fn any_text() -> impl Strategy<Value = String> {
    prop_oneof![
        // Whole Unicode, and characters that mean something somewhere.
        "\\PC{0,20}",
        any::<String>(),
        "[\\x00-\\x20/\\\\%?#&=+~.:@*\\[\\]\u{feff}\u{202e}\u{e000}]{1,10}",
        "a{60,70}",
        (1..3usize).prop_map(|kilobytes| "\u{e000}".repeat(kilobytes * 1024)),
        select(vec![
            "at(9999-12-31T23:59:00)",
            "at(0000-00-00T00:00:00)",
            "at(2027-01-04T13:00:00)",
            "rate(1 minute)",
            "rate(4294967296 days)",
            "cron(0 0 31 2 ? *)",
            "cron(* * * * * *)",
            "cron(0/1 0-0 ? * 1#1 2199)",
            "2027-01-05T13:00:00",
            "9999-12-31T23:59:00",
            "https://shop.example/a",
            "https://127.0.0.1/",
            "https://[::1]:0/",
            "ftp://a@b/",
            "https://a..b/",
            "https://xn--a/",
            "FLEXIBLE",
            "OFF",
            "FAILED",
            "Europe/Berlin",
            "../../etc/localtime",
            "9223372036854775807.a",
            "-9223372036854775808.a",
            "-1.~",
        ])
        .prop_map(str::to_owned),
    ]
}

fn any_json() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<f64>().prop_map(Value::from),
        (0..100i64).prop_map(Value::from),
        any_text().prop_map(Value::from),
    ];
    leaf.prop_recursive(4, 16, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::from),
            prop::collection::vec((any_text(), inner), 0..4)
                .prop_map(|fields| Value::Object(fields.into_iter().collect())),
        ]
    })
}

/// A body that is right, except perhaps for some of its fields.
fn any_body() -> impl Strategy<Value = Vec<u8>> {
    let schedule = json!({
        "ScheduleExpression": "at(2027-01-04T13:00:00)",
        "ScheduleExpressionTimezone": "UTC",
        "StartDate": null,
        "EndDate": null,
        "FlexibleTimeWindow": { "Mode": "FLEXIBLE", "MaximumWindowInMinutes": 5 },
        "Target": {
            "Url": "https://shop.example/hook",
            "Input": "{}",
            "RetryPolicy": { "MaximumRetryAttempts": 1, "MaximumEventAgeInSeconds": 60 }
        },
        "ClientToken": "token"
    });
    let bodies = vec![
        schedule,
        json!({ "Url": "https://shop.example/", "Code": "wrong" }),
        json!({ "Url": "https://shop.example/" }),
        json!({ "Tenant": "globex" }),
        json!({ "Access": "BLOCKED" }),
    ];
    let changes = prop::collection::vec((any::<Index>(), any_json()), 0..3);
    prop_oneof![
        8 => (select(bodies), changes).prop_map(|(mut body, changes)| {
            for (place, value) in changes {
                let mut places = Vec::new();
                find_places(&body, String::new(), &mut places);
                *body.pointer_mut(place.get(&places)).unwrap() = value;
            }
            body.to_string().into_bytes()
        }),
        1 => any_json().prop_map(|value| value.to_string().into_bytes()),
        1 => prop::collection::vec(any::<u8>(), 0..200),
        1 => select(vec!["[", "{\"a\":", "\u{feff}{}", "{}{}", "\"\\ud800\"", "1e999"])
            .prop_map(|text| text.repeat(5000).into_bytes()),
    ]
}

/// Every value in a body, as JSON pointers.
fn find_places(value: &Value, place: String, places: &mut Vec<String>) {
    if let Value::Object(fields) = value {
        for (name, value) in fields {
            let name = name.replace('~', "~0").replace('/', "~1");
            find_places(value, format!("{place}/{name}"), places);
        }
    }
    places.push(place);
}

/// Writes a text so that it can be in a URL.
fn escape(text: &str) -> String {
    url::form_urlencoded::byte_serialize(text.as_bytes()).collect()
}

fn any_path() -> impl Strategy<Value = String> {
    let name = prop_oneof![
        3 => select(vec!["a", "b", "c", "d"]).prop_map(str::to_owned),
        1 => any_text().prop_map(|text| escape(&text)),
        1 => select(vec!["%ff", "%", "%zz", "..", "%2e%2e", "a%2fb", "a%00"]).prop_map(str::to_owned),
    ];
    let hash = "0".repeat(64);
    let route = select(vec![
        "/schedules/{}".to_owned(),
        "/schedules".to_owned(),
        "/targets".to_owned(),
        "/targets/confirm".to_owned(),
        "/failure-messages".to_owned(),
        "/signing-secrets".to_owned(),
        "/admin/keys/{}".to_owned(),
        format!("/admin/keys/{hash}"),
        "/admin/hosts".to_owned(),
        "/admin/hosts/{}".to_owned(),
        "/admin/tenants/{}/schedules".to_owned(),
        "/{}".to_owned(),
    ]);
    let parameter = select(vec![
        "State",
        "Since",
        "MaxResults",
        "NextToken",
        "Url",
        "X",
    ]);
    let value = prop_oneof![any_text(), "[0-9]{1,30}"];
    let parameters = prop::collection::vec((parameter, value), 0..3);
    (route, name, parameters).prop_map(|(route, name, parameters)| {
        let mut path = route.replace("{}", &name);
        for (index, (name, value)) in parameters.iter().enumerate() {
            path += if index == 0 { "?" } else { "&" };
            path += &format!("{name}={}", escape(value));
        }
        path
    })
}

fn any_call() -> impl Strategy<Value = Call> {
    let method = select(vec![
        Method::GET,
        Method::POST,
        Method::PUT,
        Method::DELETE,
        Method::PATCH,
        Method::HEAD,
    ]);
    let key = prop_oneof![6 => Just("acme"), 6 => Just("admin"), 1 => Just("wrong")];
    (method, any_path(), key, any_body()).prop_map(|(method, path, key, body)| Call {
        method,
        path,
        key,
        body,
    })
}

fn check(call: &Call, answer: &Answer) -> Result<(), TestCaseError> {
    prop_assert!(answer.reads <= MOST_READS, "{} reads", answer.reads);
    prop_assert!(answer.writes <= MOST_WRITES, "{} writes", answer.writes);
    if answer.status.is_success() {
        return Ok(());
    }
    prop_assert!(answer.status.is_client_error(), "{}", answer.status);
    if call.method == Method::HEAD || answer.status == StatusCode::NOT_FOUND {
        return Ok(());
    }
    let length = answer.body.len();
    prop_assert!(length <= LONGEST_ERROR, "an answer of {length} bytes");
    let error: Value = serde_json::from_slice(&answer.body).unwrap();
    for field in ["Reason", "Message"] {
        prop_assert!(error[field].is_string(), "{error}");
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    /// Whatever a caller sends, it gets a clear answer, and causes a limited amount of
    /// work. The service never takes the caller's mistake for one of its own.
    #[test]
    fn any_call_gets_a_clear_answer_and_costs_little(
        calls in prop::collection::vec(any_call(), 1..12)
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let server = TestServer::start().await;
            for call in calls {
                let body = call.body.clone();
                let answer = server.call(call.method.clone(), &call.path, call.key, body).await;
                check(&call, &answer)?;
            }
            Ok::<_, TestCaseError>(())
        })?;
    }
}
