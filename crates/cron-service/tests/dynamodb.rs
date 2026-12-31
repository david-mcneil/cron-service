//! Runs whole servers with DynamoDB as their store, to find what tests with the
//! in-memory store cannot show.
//!
//! They need DynamoDB Local, a version of DynamoDB for one machine.
//! `scripts/test-dynamodb.sh` starts it and runs these tests, which are ignored
//! otherwise.

#![cfg(feature = "dynamodb")]
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "a test fails by panicking"
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::{Duration, SystemTime};

use axum::Router;
use axum::http::HeaderMap;
use axum::routing::post;
use cron_service::{Config, Server, StartError};
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

/// The hash of the key "secret", which is the admin key and also the key of
/// the tenant "acme".
const HASH: &str = "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";

/// Makes the key known to all servers that start later.
async fn add_key(server: &Server) {
    let client = Client::builder().no_proxy().build().unwrap();
    let added = client
        .put(format!("http://{}/admin/keys/{HASH}", server.address()))
        .bearer_auth("secret")
        .json(&json!({ "Tenant": "acme" }))
        .send();
    assert_eq!(added.await.unwrap().status(), StatusCode::OK);
}

fn config(table: &str, create_table: bool) -> Config {
    config_with(table, create_table, false)
}

fn config_with(table: &str, create_table: bool, require_registered_targets: bool) -> Config {
    let endpoint = std::env::var("DYNAMODB_ENDPOINT")
        .expect("DYNAMODB_ENDPOINT must be set to the address of DynamoDB Local");
    Config::parse(&format!(
        r#"
        listen = "127.0.0.1:0"
        admin_keys = ["{HASH}"]
        signing_keys = ["{HASH}"]
        [store]
        kind = "dynamodb"
        table = "{table}"
        endpoint = "{endpoint}"
        create_table = {create_table}
        [delivery]
        allow_any_address = true
        require_registered_targets = {require_registered_targets}
        "#
    ))
    .unwrap()
}

#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn a_server_does_not_start_without_its_table() {
    let error = Server::start(config("no-such-table", false)).await.err();
    assert!(matches!(error, Some(StartError::Store(_))), "{error:?}");
}

/// Two servers share a table. The one that accepted the schedule goes away
/// before the target accepts the event, and the other one delivers it.
#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn a_schedule_outlives_the_server_that_accepted_it() {
    let (sender, mut received) = mpsc::channel(10);
    let open = Arc::new(AtomicBool::new(false));
    let is_open = open.clone();
    let hook = Router::new().route(
        "/hook",
        post(async move |headers: HeaderMap, body: String| {
            if !is_open.load(Relaxed) {
                return StatusCode::SERVICE_UNAVAILABLE;
            }
            let id = headers["idempotency-key"].to_str().unwrap().to_owned();
            sender.send((id, body)).await.unwrap();
            StatusCode::OK
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_url = format!("http://{}/hook", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, hook).await });

    let nanos = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let table = format!("cron-service-{nanos}");
    let first = Server::start(config(&table, true)).await.unwrap();
    add_key(&first).await;
    let second = Server::start(config(&table, false)).await.unwrap();

    let time = jiff::Timestamp::now();
    // Large enough to be stored apart from the schedule.
    let input = "hello".repeat(2000);
    let client = Client::builder().no_proxy().build().unwrap();
    let created: Value = client
        .post(format!("http://{}/schedules/a", first.address()))
        .bearer_auth("secret")
        .json(&json!({
            "ScheduleExpression": time.strftime("at(%Y-%m-%dT%H:%M:00)").to_string(),
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": { "Url": hook_url, "Input": input }
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(created["State"], "SCHEDULED");
    first.stop().await;
    open.store(true, Relaxed);

    let delivery = tokio::time::timeout(Duration::from_secs(30), received.recv());
    let (event_id, body) = delivery.await.unwrap().unwrap();
    assert_eq!(event_id, created["EventId"].as_str().unwrap());
    assert_eq!(body, input);

    let url = format!("http://{}/schedules/a", second.address());
    for _ in 0..50 {
        let request = client.get(&url).bearer_auth("secret");
        let schedule: Value = request.send().await.unwrap().json().await.unwrap();
        if schedule["State"] == "DELIVERED" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the outcome was not stored");
}

#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn failed_schedules_are_listed_page_by_page() {
    let hook = Router::new().route("/hook", post(async || axum::http::StatusCode::BAD_REQUEST));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_url = format!("http://{}/hook", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, hook).await });

    let nanos = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let table = format!("cron-service-failed-{nanos}");
    let server = Server::start(config(&table, true)).await.unwrap();
    add_key(&server).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://{}/schedules", server.address());
    let time = jiff::Timestamp::now();
    for name in ["a", "b", "c"] {
        let created = client
            .post(format!("{url}/{name}"))
            .bearer_auth("secret")
            .json(&json!({
                "ScheduleExpression": time.strftime("at(%Y-%m-%dT%H:%M:00)").to_string(),
                "FlexibleTimeWindow": { "Mode": "OFF" },
                "Target": { "Url": hook_url }
            }))
            .send();
        assert_eq!(created.await.unwrap().status(), StatusCode::OK);
    }
    let get = async |query: String| -> Value {
        let request = client
            .get(format!("{url}?State=FAILED{query}"))
            .bearer_auth("secret");
        let response = request.send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{query}");
        response.json().await.unwrap()
    };
    let started = std::time::Instant::now();
    while get(String::new()).await["Schedules"]
        .as_array()
        .unwrap()
        .len()
        < 3
    {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "not all failed"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let (mut names, mut token) = (Vec::new(), String::new());
    loop {
        let page = get(format!("&MaxResults=1{token}")).await;
        for schedule in page["Schedules"].as_array().unwrap() {
            names.push(schedule["Name"].as_str().unwrap().to_owned());
        }
        let Some(next) = page["NextToken"].as_str() else {
            break;
        };
        token = format!("&NextToken={next}");
    }
    names.sort();
    assert_eq!(names, ["a", "b", "c"]);
    // DynamoDB refuses a position outside the query, so none may reach it.
    for token in ["0.a", "9223372036854775807.a", "-9223372036854775808.a"] {
        get(format!("&NextToken={token}")).await;
    }
}

/// The input is large enough to have an item of its own.
#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn a_recurring_schedule_moves_on_to_its_next_run() {
    let hook = Router::new().route("/hook", post(async |body: String| body));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hook_url = format!("http://{}/hook", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, hook).await });

    let nanos = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let table = format!("cron-service-recurring-{nanos}");
    let server = Server::start(config(&table, true)).await.unwrap();
    add_key(&server).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://{}/schedules/a", server.address());
    let created = client
        .post(&url)
        .bearer_auth("secret")
        .json(&json!({
            "ScheduleExpression": "rate(1 minute)",
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": { "Url": hook_url, "Input": "hello".repeat(2000) }
        }))
        .send();
    assert_eq!(created.await.unwrap().status(), StatusCode::OK);
    for _ in 0..200 {
        let request = client.get(&url).bearer_auth("secret");
        let schedule: Value = request.send().await.unwrap().json().await.unwrap();
        if schedule["LastRun"]["State"] == "DELIVERED" {
            assert_eq!(schedule["State"], "SCHEDULED");
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("it did not move on");
}

#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn schedules_are_updated_listed_and_stopped() {
    let nanos = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let table = format!("cron-service-list-{nanos}");
    let server = Server::start(config(&table, true)).await.unwrap();
    add_key(&server).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let send = async |method: Method, path: &str, body: Value| -> Value {
        let url = format!("http://{}{path}", server.address());
        let request = client.request(method, url).bearer_auth("secret");
        let response = request.json(&body).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        response.json().await.unwrap()
    };
    let body = |rule: &str, input: &str| {
        json!({
            "ScheduleExpression": rule,
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": { "Url": "http://localhost:1/", "Input": input }
        })
    };
    let (daily, large) = ("cron(0 0 * * ? *)", "hello".repeat(2000));
    let created = send(Method::POST, "/schedules/a", body(daily, "small")).await;
    for name in ["b", "c"] {
        let path = format!("/schedules/{name}");
        send(Method::POST, &path, body(daily, &large)).await;
    }
    for input in [large.as_str(), "small"] {
        send(Method::PUT, "/schedules/a", body(daily, input)).await;
        let updated = send(Method::GET, "/schedules/a", json!({})).await;
        assert_eq!(updated["Target"]["Input"], input);
        assert_eq!(updated["CreationTime"], created["CreationTime"]);
    }
    let moved = body("cron(0 12 * * ? *)", "small");
    let moved = send(Method::PUT, "/schedules/a", moved).await;
    assert_ne!(moved["FireTime"], created["FireTime"]);

    let (mut names, mut path) = (Vec::new(), "/schedules?MaxResults=1".to_owned());
    loop {
        let page = send(Method::GET, &path, json!({})).await;
        for schedule in page["Schedules"].as_array().unwrap() {
            names.push(schedule["Name"].as_str().unwrap().to_owned());
        }
        let Some(token) = page["NextToken"].as_str() else {
            break;
        };
        path = format!("/schedules?MaxResults=1&NextToken={token}");
    }
    assert_eq!(names, ["a", "b", "c"]);
    for token in ["0.a", "9223372036854775807.a", "-9223372036854775808.a"] {
        let path = format!("/schedules?NextToken={token}");
        send(Method::GET, &path, json!({})).await;
    }

    let stopped = send(Method::DELETE, "/admin/tenants/acme/schedules", json!({}));
    assert_eq!(stopped.await, json!({ "Stopped": 3 }));
    let schedule = send(Method::GET, "/schedules/b", json!({})).await;
    assert_eq!(schedule["State"], "CANCELLED");
}

/// Two servers share the targets and the rules for hosts.
#[tokio::test]
#[ignore = "needs DynamoDB Local"]
async fn targets_and_host_rules_are_shared() {
    let (sender, mut received) = mpsc::channel(10);
    let hook = post(async move |body: String| {
        let body: Value = serde_json::from_str(&body).unwrap();
        sender.send(body).await.unwrap();
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    let router = Router::new().route("/hook", hook);
    tokio::spawn(async move { axum::serve(listener, router).await });

    let nanos = SystemTime::UNIX_EPOCH.elapsed().unwrap().as_nanos();
    let table = format!("cron-service-targets-{nanos}");
    let first = Server::start(config_with(&table, true, true))
        .await
        .unwrap();
    add_key(&first).await;
    let second = Server::start(config_with(&table, false, true))
        .await
        .unwrap();
    let client = Client::builder().no_proxy().build().unwrap();
    let call = async |server: &Server, method: Method, path: &str, body: Value| {
        let request = client.request(method, format!("http://{}{path}", server.address()));
        let request = request.bearer_auth("secret").json(&body);
        let response = request.send().await.unwrap();
        let status = response.status();
        let text = response.text().await.unwrap();
        (
            status,
            serde_json::from_str::<Value>(&text).unwrap_or_default(),
        )
    };
    let ok = StatusCode::OK;
    // Two days, so that it lies ahead even if midnight passes now.
    let start = jiff::Timestamp::now() + Duration::from_secs(2 * 24 * 60 * 60);
    let schedule = json!({
        "ScheduleExpression": "rate(1 day)",
        "StartDate": start.strftime("%Y-%m-%dT00:00:00").to_string(),
        "FlexibleTimeWindow": { "Mode": "OFF" },
        "Target": { "Url": url }
    });
    let create = async |server: &Server, name: &str| {
        let path = format!("/schedules/{name}");
        call(server, Method::POST, &path, schedule.clone()).await.0
    };

    // The second code replaces the first one.
    for _ in 0..2 {
        let answer = call(&first, Method::POST, "/targets", json!({ "Url": url })).await;
        assert_eq!((answer.0, &answer.1["State"]), (ok, &json!("PENDING")));
    }
    let codes =
        [received.recv().await, received.recv().await].map(|sent| sent.unwrap()["Code"].clone());
    assert_eq!(create(&second, "a").await, StatusCode::BAD_REQUEST);
    for (code, expected) in codes.iter().zip([StatusCode::BAD_REQUEST, ok]) {
        let body = json!({ "Url": url, "Code": code });
        let answer = call(&second, Method::POST, "/targets/confirm", body).await;
        assert_eq!(answer.0, expected);
    }
    let (_, listed) = call(&first, Method::GET, "/targets", Value::Null).await;
    assert_eq!(listed["Targets"][0]["State"], "CONFIRMED");
    assert_eq!(listed["Targets"][0].get("ExpirationTime"), None);
    assert_eq!(create(&first, "a").await, ok);

    let rule = "/admin/hosts/127.0.0.1";
    for access in ["ALLOWED", "BLOCKED"] {
        let answer = call(&first, Method::PUT, rule, json!({ "Access": access })).await;
        assert_eq!(answer.0, ok);
        // Reading the list also brings the second server up to date.
        let (_, listed) = call(&second, Method::GET, "/admin/hosts", Value::Null).await;
        assert_eq!(listed["Hosts"][0]["Access"], access);
    }
    assert_eq!(create(&second, "b").await, StatusCode::BAD_REQUEST);
    let removed = [
        call(&first, Method::DELETE, rule, Value::Null).await.0,
        call(
            &first,
            Method::DELETE,
            &format!("/targets?Url={url}"),
            Value::Null,
        )
        .await
        .0,
    ];
    assert_eq!(removed, [StatusCode::NO_CONTENT; 2]);
    let (_, listed) = call(&second, Method::GET, "/admin/hosts", Value::Null).await;
    assert_eq!(listed["Hosts"], json!([]));
    let (_, listed) = call(&second, Method::GET, "/targets", Value::Null).await;
    assert_eq!(listed["Targets"], json!([]));
}
