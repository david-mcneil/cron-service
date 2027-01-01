//! Calls a complete development server over HTTP, the way a caller would. These
//! tests also serve as examples of how to use the API.

#![expect(
    clippy::indexing_slicing,
    clippy::unwrap_used,
    reason = "a test fails by panicking"
)]

use std::time::{Duration, Instant};

use cron_service::{Server, dev};
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode};
use serde_json::{Value, json};

/// Of the key `dev`.
const DEV_HASH: &str = "ef260e9aa3c673af240d17a2660480361a8e081d1ffeca2a5ed0e3219fc18567";

struct TestServer {
    server: Server,
    url: String,
    client: Client,
}

impl TestServer {
    async fn start() -> Self {
        let server = dev::start(0).await.unwrap();
        Self {
            url: format!("http://{}", server.address()),
            client: Client::builder().no_proxy().build().unwrap(),
            server,
        }
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.url))
            .bearer_auth(dev::API_KEY)
    }

    async fn create(&self, name: &str, body: &Value) -> Response {
        self.request(Method::POST, &format!("/schedules/{name}"))
            .json(body)
            .send()
            .await
            .unwrap()
    }

    async fn get(&self, name: &str) -> Value {
        let path = format!("/schedules/{name}");
        let response = self.request(Method::GET, &path).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        response.json().await.unwrap()
    }

    /// A request for delivery to the inbox after some seconds.
    fn body(&self, minutes_ahead: u64, inbox_path: &str) -> Value {
        json!({
            "ScheduleExpression": in_minutes(minutes_ahead),
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": {
                "Url": format!("{}/dev/inbox/{inbox_path}", self.url),
                "Input": "{\"order\":42}"
            },
            "ClientToken": "token"
        })
    }

    async fn inbox(&self) -> Vec<Value> {
        let response = self
            .request(Method::GET, "/dev/inbox")
            .send()
            .await
            .unwrap();
        response.json().await.unwrap()
    }

    async fn wait_for_state(&self, name: &str, state: &str) -> Value {
        let started = Instant::now();
        loop {
            let schedule = self.get(name).await;
            if schedule["State"] == state {
                return schedule;
            }
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "still not {state}: {schedule}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// With 0, the event is due since the start of this minute, so at once.
fn in_minutes(minutes: u64) -> String {
    let time = jiff::Timestamp::now() + Duration::from_secs(60 * minutes);
    time.strftime("at(%Y-%m-%dT%H:%M:00)").to_string()
}

#[tokio::test]
async fn an_event_is_delivered_once() {
    let server = TestServer::start().await;
    let created = server.create("order-42", &server.body(0, "orders")).await;
    assert_eq!(created.status(), StatusCode::OK);
    let created: Value = created.json().await.unwrap();
    assert_eq!(created["State"], "SCHEDULED");

    let delivered = server.wait_for_state("order-42", "DELIVERED").await;
    assert_eq!(delivered["Attempts"], 1);
    assert!(delivered["FinishTime"].as_str() >= created["FireTime"].as_str());

    // Long enough for a second delivery to show up, if there were one.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let inbox = server.inbox().await;
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0]["Path"], "orders");
    assert_eq!(inbox[0]["ScheduleName"], "order-42");
    assert_eq!(inbox[0]["EventId"], created["EventId"]);
    assert_eq!(inbox[0]["Body"], "{\"order\":42}");
    server.server.stop().await;
}

#[tokio::test]
async fn a_failed_delivery_is_retried_with_the_same_event_id() {
    let server = TestServer::start().await;
    let body = server.body(0, "orders?status=503&times=1");
    assert!(server.create("a", &body).await.status().is_success());

    let delivered = server.wait_for_state("a", "DELIVERED").await;
    assert_eq!(delivered["Attempts"], 2);
    let inbox = server.inbox().await;
    assert_eq!(inbox.len(), 2);
    assert_eq!([&inbox[0]["Status"], &inbox[1]["Status"]], [503, 200]);
    assert_eq!(inbox[0]["EventId"], inbox[1]["EventId"]);
}

#[tokio::test]
async fn a_refused_event_fails_without_a_retry() {
    let server = TestServer::start().await;
    let body = server.body(0, "orders?status=400");
    assert!(server.create("a", &body).await.status().is_success());

    let failed = server.wait_for_state("a", "FAILED").await;
    assert_eq!(failed["Attempts"], 1);
    assert_eq!(failed["LastError"], "the target answered with status 400");
}

#[tokio::test]
async fn failed_events_can_be_listed() {
    let server = TestServer::start().await;
    let get = async |query: &str| {
        let request = server.request(Method::GET, &format!("/schedules?{query}"));
        let response = request.send().await.unwrap();
        let status = response.status();
        (status, response.json::<Value>().await.unwrap())
    };
    let (status, none) = get("State=FAILED").await;
    assert_eq!((status, none), (StatusCode::OK, json!({ "Schedules": [] })));

    for name in ["a", "b", "c"] {
        let body = server.body(0, "orders?status=400");
        assert!(server.create(name, &body).await.status().is_success());
        server.wait_for_state(name, "FAILED").await;
    }
    server.create("later", &server.body(10, "orders")).await;

    // Two events can fail in the same millisecond, so only the set is certain.
    let (mut names, mut query) = (Vec::new(), "State=FAILED&MaxResults=2".to_owned());
    loop {
        let (status, page) = get(&query).await;
        assert_eq!(status, StatusCode::OK);
        for schedule in page["Schedules"].as_array().unwrap() {
            let name = schedule["Name"].as_str().unwrap();
            let mut full = server.get(name).await;
            full["Target"].as_object_mut().unwrap().remove("Input");
            assert_eq!(*schedule, full);
            names.push(name.to_owned());
        }
        let Some(token) = page["NextToken"].as_str() else {
            break;
        };
        query = format!("State=FAILED&MaxResults=2&NextToken={token}");
    }
    names.sort();
    assert_eq!(names, ["a", "b", "c"]);
    let (_, none) = get("State=FAILED&Since=2100-01-01T00:00:00").await;
    assert_eq!(none["Schedules"], json!([]));

    for bad in [
        "Since=2100-01-01T00:00:00",
        "State=DELIVERED",
        "State=FAILED&MaxResults=x",
        "State=FAILED&Other=1",
        "State=FAILED&NextToken=x",
    ] {
        let (status, error) = get(bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
        assert_eq!(error["Reason"], "INVALID_REQUEST");
    }
}

#[tokio::test]
async fn a_canceled_event_is_not_delivered() {
    let server = TestServer::start().await;
    // It is due at once, but its target refuses it, so it is canceled while it
    // waits for a retry.
    let body = server.body(0, "orders?status=503&times=100");
    assert!(server.create("a", &body).await.status().is_success());
    let started = Instant::now();
    while server.inbox().await.is_empty() {
        assert!(started.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let cancel = async || {
        let request = server.request(Method::DELETE, "/schedules/a");
        request.send().await.unwrap()
    };
    // Refused as long as an attempt is in progress.
    while cancel().await.status() == StatusCode::CONFLICT {
        assert!(started.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let canceled: Value = cancel().await.json().await.unwrap();
    assert_eq!(canceled["State"], "CANCELED");

    // Longer than the wait for any of the first retries.
    let attempts = server.inbox().await.len();
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert_eq!(server.inbox().await.len(), attempts);
}

#[tokio::test]
async fn a_repeated_create_call_is_recognized() {
    let server = TestServer::start().await;
    let mut body = server.body(10, "orders");
    let first: Value = server.create("a", &body).await.json().await.unwrap();
    let second: Value = server.create("a", &body).await.json().await.unwrap();
    assert_eq!(first, second);

    body["Target"]["Input"] = json!("something else");
    let changed = server.create("a", &body).await;
    assert_eq!(changed.status(), StatusCode::CONFLICT);
    let error: Value = changed.json().await.unwrap();
    assert_eq!(error["Reason"], "TOKEN_REUSED");
    body.as_object_mut().unwrap().remove("ClientToken");
    let error: Value = server.create("a", &body).await.json().await.unwrap();
    assert_eq!(error["Reason"], "NAME_TAKEN");
}

#[tokio::test]
async fn bad_requests_get_a_clear_answer() {
    let server = TestServer::start().await;
    let status = async |request: RequestBuilder| request.send().await.unwrap().status();
    let valid = server.body(10, "orders");

    let mut unix_cron = valid.clone();
    unix_cron["ScheduleExpression"] = json!("cron(0 12 * * *)");
    let response = server.create("a", &unix_cron).await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error: Value = response.json().await.unwrap();
    assert_eq!(error["Reason"], "INVALID_REQUEST");
    assert!(error["Message"].as_str().unwrap().contains("six fields"));

    let bad_name = server.create("a%23b", &valid).await;
    assert_eq!(bad_name.status(), StatusCode::BAD_REQUEST);

    let policy = "/Target/RetryPolicy";
    let refused = [
        (
            format!("{policy}/MaximumRetryAttempts"),
            json!(21),
            "MaximumRetryAttempts must be at most 20",
        ),
        (
            format!("{policy}/MaximumEventAgeInSeconds"),
            json!(59),
            "MaximumEventAgeInSeconds must be between 60 and 86400",
        ),
        (
            format!("{policy}/MaximumEventAgeInSeconds"),
            json!(86_401),
            "MaximumEventAgeInSeconds must be between 60 and 86400",
        ),
        (
            "/Target/Input".to_owned(),
            json!("x".repeat(64 * 1024 + 1)),
            "Target.Input is longer than 65536 bytes",
        ),
        (
            "/Target/Url".to_owned(),
            json!(format!("https://example.com/{}", "x".repeat(2048))),
            "the target URL is longer than 2048 characters",
        ),
        (
            "/ClientToken".to_owned(),
            json!("x".repeat(65)),
            "ClientToken must be 1 to 64 letters, digits, hyphens or underscores",
        ),
    ];
    let mut complete = valid.clone();
    complete["ClientToken"] = json!("t");
    complete["Target"]["RetryPolicy"] =
        json!({ "MaximumRetryAttempts": 20, "MaximumEventAgeInSeconds": 86_400 });
    for (field, value, message) in refused {
        let reason = match field.as_str() {
            "/Target/Url" => "TARGET_NOT_ALLOWED",
            _ => "INVALID_REQUEST",
        };
        let mut body = complete.clone();
        *body.pointer_mut(&field).unwrap() = value;
        let response = server.create("a", &body).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let error: Value = response.json().await.unwrap();
        assert_eq!(error, json!({ "Reason": reason, "Message": message }));
    }

    let huge = server
        .request(Method::POST, "/schedules/a")
        .body("x".repeat(500 * 1024));
    assert_eq!(status(huge).await, StatusCode::PAYLOAD_TOO_LARGE);

    let missing = server.request(Method::GET, "/schedules/missing");
    assert_eq!(status(missing).await, StatusCode::NOT_FOUND);
    let no_route = server.request(Method::GET, "/nothing");
    assert_eq!(status(no_route).await, StatusCode::NOT_FOUND);
    let no_method = server.request(Method::PATCH, "/schedules/a");
    assert_eq!(status(no_method).await, StatusCode::METHOD_NOT_ALLOWED);

    let url = format!("{}/schedules/a", server.url);
    let no_key = server.client.get(&url).send().await.unwrap();
    assert_eq!(no_key.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(no_key.headers()["www-authenticate"], "Bearer");
    assert_eq!(
        status(server.client.get(&url).bearer_auth("wrong")).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn health_and_metrics_need_no_key() {
    let server = TestServer::start().await;
    let get = async |path: &str| {
        let url = format!("{}{path}", server.url);
        server.client.get(url).send().await.unwrap()
    };
    assert_eq!(get("/health").await.status(), StatusCode::OK);
    server.create("a", &server.body(0, "orders")).await;
    server.wait_for_state("a", "DELIVERED").await;
    let metrics = get("/metrics").await.text().await.unwrap();
    assert!(metrics.contains(r#"cron_attempts_total{outcome="delivered"} 1"#));
    assert!(metrics.contains("cron_shards_held 256"));
    assert!(metrics.contains("cron_waiting 0"));
    assert!(metrics.contains("cron_delivery_seconds_count 1"));
    assert!(metrics.contains(r#"cron_store_call_seconds_count{operation="put",result="ok"}"#));
    assert!(!metrics.contains("cron_api_request_seconds_count 0"));
}

#[tokio::test]
async fn a_server_can_be_stopped_with_deliveries_pending() {
    let server = TestServer::start().await;
    server.create("a", &server.body(10, "orders")).await;
    let started = Instant::now();
    server.server.stop().await;
    assert!(started.elapsed() < Duration::from_secs(5));
    let url = format!("{}/health", server.url);
    assert!(server.client.get(url).send().await.is_err());
}

#[tokio::test]
async fn a_dropped_server_stops() {
    let TestServer {
        server,
        url,
        client,
    } = TestServer::start().await;
    drop(server);
    let started = Instant::now();
    while client.get(format!("{url}/health")).send().await.is_ok() {
        assert!(started.elapsed() < Duration::from_secs(5), "still running");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn an_operator_manages_the_keys_of_tenants() {
    let server = TestServer::start().await;
    // The hash of "secret".
    let hash = "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";
    let admin = async |method: Method, path: &str, key: &str, body: &str| {
        let url = format!("{}/admin/keys/{path}", server.url);
        let request = server.client.request(method, url).bearer_auth(key);
        let response = request.body(body.to_owned()).send().await.unwrap();
        (response.status(), response.text().await.unwrap())
    };
    let status_with_new_key = async || {
        let request = server.client.get(format!("{}/schedules/a", server.url));
        let response = request.bearer_auth("secret").send().await.unwrap();
        response.status()
    };
    let (acme, globex) = (r#"{"Tenant":"acme"}"#, r#"{"Tenant":"globex"}"#);

    assert_eq!(status_with_new_key().await, StatusCode::UNAUTHORIZED);
    for _ in 0..2 {
        let (status, body) = admin(Method::PUT, hash, dev::ADMIN_KEY, acme).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert!(body.contains(r#""Tenant":"acme""#), "{body}");
    }
    assert_eq!(status_with_new_key().await, StatusCode::NOT_FOUND);

    // Neither kind of key opens the routes of the other.
    let (status, _) = admin(Method::GET, hash, dev::API_KEY, "").await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let request = server.client.get(format!("{}/schedules/a", server.url));
    let response = request.bearer_auth(dev::ADMIN_KEY).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    for (method, path, body, expected) in [
        (Method::GET, hash, "", StatusCode::OK),
        (Method::PUT, hash, globex, StatusCode::CONFLICT),
        (Method::PUT, "secret", acme, StatusCode::BAD_REQUEST),
        (Method::PUT, "%FF", acme, StatusCode::BAD_REQUEST),
        (
            Method::PUT,
            hash,
            r#"{"Tenant":"a b"}"#,
            StatusCode::BAD_REQUEST,
        ),
        (Method::PUT, hash, "{}", StatusCode::BAD_REQUEST),
        (Method::POST, hash, acme, StatusCode::METHOD_NOT_ALLOWED),
        (Method::DELETE, hash, "", StatusCode::NO_CONTENT),
        (Method::DELETE, hash, "", StatusCode::NO_CONTENT),
        (Method::GET, hash, "", StatusCode::NOT_FOUND),
    ] {
        let context = format!("{method} {path} {body}");
        let (status, _) = admin(method, path, dev::ADMIN_KEY, body).await;
        assert_eq!(status, expected, "{context}");
    }
    assert_eq!(status_with_new_key().await, StatusCode::UNAUTHORIZED);
}

/// Without a start date, the first run comes at once, and the next one a minute
/// later.
#[tokio::test]
async fn a_recurring_schedule_goes_on_until_it_is_canceled() {
    let server = TestServer::start().await;
    let mut body = server.body(0, "again?status=503&times=1");
    body["ScheduleExpression"] = json!("rate(1 minute)");
    let created: Value = server.create("a", &body).await.json().await.unwrap();
    assert_eq!(created["State"], "SCHEDULED");
    assert_eq!(created["ScheduleExpression"], "rate(1 minute)");

    let started = Instant::now();
    let after_run = loop {
        let schedule = server.get("a").await;
        if schedule["LastRun"].is_object() {
            break schedule;
        }
        assert!(started.elapsed() < Duration::from_secs(20), "{schedule}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(after_run["State"], "SCHEDULED");
    assert_eq!(after_run["LastRun"]["State"], "DELIVERED");
    assert_eq!(after_run["LastRun"]["Attempts"], 2);
    assert_eq!(after_run["LastRun"]["ScheduleTime"], created["FireTime"]);
    let time = |schedule: &Value| -> jiff::Timestamp {
        schedule["FireTime"].as_str().unwrap().parse().unwrap()
    };
    assert_eq!(
        time(&after_run).duration_since(time(&created)).as_secs(),
        60
    );

    // Both attempts are for the same run, which is not the next one.
    let inbox = server.inbox().await;
    assert_eq!(inbox.len(), 2);
    for event in &inbox {
        assert_eq!(event["EventId"], created["EventId"]);
        assert_eq!(event["ScheduleTime"], created["FireTime"]);
    }
    assert_ne!(after_run["EventId"], created["EventId"]);

    let request = server.request(Method::DELETE, "/schedules/a");
    let canceled: Value = request.send().await.unwrap().json().await.unwrap();
    assert_eq!(canceled["State"], "CANCELED");
}

#[tokio::test]
async fn a_schedule_can_be_updated() {
    let server = TestServer::start().await;
    let put = async |body: &Value| {
        let request = server.request(Method::PUT, "/schedules/a").json(body);
        let response = request.send().await.unwrap();
        (response.status(), response.json::<Value>().await.unwrap())
    };
    let mut body = server.body(60, "old");
    assert_eq!(put(&body).await.0, StatusCode::BAD_REQUEST);
    body.as_object_mut().unwrap().remove("ClientToken");
    assert_eq!(put(&body).await.0, StatusCode::NOT_FOUND);
    let created: Value = server.create("a", &body).await.json().await.unwrap();

    body["Target"]["Url"] = json!(format!("{}/dev/inbox/new", server.url));
    let (status, updated) = put(&body).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(updated["Target"]["Url"], body["Target"]["Url"]);
    assert_eq!(updated["FireTime"], created["FireTime"]);
    assert_eq!(updated["EventId"], created["EventId"]);
    assert_eq!(server.get("a").await, updated);

    body["ScheduleExpression"] = json!(in_minutes(0));
    assert_eq!(put(&body).await.0, StatusCode::OK);
    server.wait_for_state("a", "DELIVERED").await;
    let inbox = server.inbox().await;
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0]["Path"], "new");

    body["ScheduleExpression"] = json!(in_minutes(5));
    let (status, error) = put(&body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{error}");
}

#[tokio::test]
async fn an_operator_can_list_and_stop_the_schedules_of_a_tenant() {
    let server = TestServer::start().await;
    for name in ["a", "b", "c"] {
        let created = server.create(name, &server.body(60, "never")).await;
        assert_eq!(created.status(), StatusCode::OK);
    }
    let send = async |method: Method, path: &str, key: &str| {
        let request = server
            .client
            .request(method, format!("{}{path}", server.url));
        let response = request.bearer_auth(key).send().await.unwrap();
        (response.status(), response.json::<Value>().await.unwrap())
    };
    let names = |list: &Value| -> Vec<String> {
        let schedules = list["Schedules"].as_array().unwrap().iter();
        schedules
            .map(|schedule| schedule["Name"].as_str().unwrap().to_owned())
            .collect()
    };
    let (_, first) = send(Method::GET, "/schedules?MaxResults=2", dev::API_KEY).await;
    let token = first["NextToken"].as_str().unwrap();
    let path = format!("/schedules?MaxResults=2&NextToken={token}");
    let (_, second) = send(Method::GET, &path, dev::API_KEY).await;
    let mut listed = [names(&first), names(&second)].concat();
    listed.sort();
    assert_eq!(listed, ["a", "b", "c"]);
    assert!(second["NextToken"].is_null());
    let path = "/schedules?Since=2027-01-05T13:00:00";
    let (status, _) = send(Method::GET, path, dev::API_KEY).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let path = "/admin/tenants/dev/schedules";
    let (status, all) = send(Method::GET, path, dev::ADMIN_KEY).await;
    assert_eq!((status, names(&all).len()), (StatusCode::OK, 3));
    let (status, _) = send(Method::DELETE, path, dev::API_KEY).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, refused) = send(Method::DELETE, path, dev::ADMIN_KEY).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(refused["Reason"], "TENANT_HAS_KEYS");
    for name in ["a", "b", "c"] {
        assert_eq!(server.get(name).await["State"], "SCHEDULED");
    }

    let key = format!("{}/admin/keys/{DEV_HASH}", server.url);
    let removed = server.client.delete(key).bearer_auth(dev::ADMIN_KEY).send();
    assert_eq!(removed.await.unwrap().status(), StatusCode::NO_CONTENT);
    let (status, stopped) = send(Method::DELETE, path, dev::ADMIN_KEY).await;
    assert_eq!((status, stopped), (StatusCode::OK, json!({ "Stopped": 3 })));
    let (_, all) = send(Method::GET, path, dev::ADMIN_KEY).await;
    for schedule in all["Schedules"].as_array().unwrap() {
        assert_eq!(schedule["State"], "CANCELED");
    }
    for (method, path) in [
        (Method::GET, "/admin/tenants/a%20b/schedules"),
        (Method::GET, "/admin/tenants/%FF/schedules"),
        (Method::DELETE, "/admin/tenants/dev/schedules?NextToken=x"),
        (Method::DELETE, "/admin/tenants/dev/schedules?State=FAILED"),
    ] {
        let (status, _) = send(method, path, dev::ADMIN_KEY).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
    }
}

/// The schedule was accepted before the operator blocked its host.
#[tokio::test]
async fn blocking_a_host_ends_the_attempts() {
    let server = TestServer::start().await;
    let body = server.body(0, "blocked?status=503");
    server.create("blocked", &body).await;
    let started = Instant::now();
    while server.get("blocked").await["LastError"].is_null() {
        assert!(started.elapsed() < Duration::from_secs(20));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let response = server
        .client
        .put(format!("{}/admin/hosts/127.0.0.1", server.url))
        .bearer_auth(dev::ADMIN_KEY)
        .json(&json!({ "Access": "BLOCKED" }))
        .send();
    assert_eq!(response.await.unwrap().status(), StatusCode::OK);
    let failed = server.wait_for_state("blocked", "FAILED").await;
    let error = failed["LastError"].as_str().unwrap();
    assert!(error.contains("operator"), "{error}");
}

/// A target checks a signature the way the specification describes it, with the
/// secret that its owner has fetched.
#[tokio::test]
async fn a_target_can_check_who_sent_an_event() {
    use axum::http::HeaderMap;
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use hmac::{Hmac, KeyInit, Mac};

    let (sender, mut received) = tokio::sync::mpsc::channel::<(HeaderMap, String)>(1);
    let hook = axum::routing::post(async move |headers: HeaderMap, body: String| {
        sender.send((headers, body)).await.unwrap();
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", listener.local_addr().unwrap());
    let router = axum::Router::new().route("/hook", hook);
    tokio::spawn(async move { axum::serve(listener, router).await });

    let server = TestServer::start().await;
    let mut body = server.body(0, "");
    body["Target"]["Url"] = url.as_str().into();
    server.create("signed", &body).await;
    let (headers, body) = received.recv().await.unwrap();

    let path = format!("/signing-secrets?Url={url}");
    let response = server.request(Method::GET, &path).send().await.unwrap();
    let secrets: Value = response.json().await.unwrap();
    let secret = secrets["Secrets"][0].as_str().unwrap();
    let secret = STANDARD.decode(secret.strip_prefix("whsec_").unwrap());
    let header = |name: &str| headers[name].to_str().unwrap();
    let signature = header("webhook-signature").strip_prefix("v1,").unwrap();
    let signature = STANDARD.decode(signature).unwrap();
    let signed = format!(
        "{}.{}.{body}",
        header("webhook-id"),
        header("webhook-timestamp")
    );
    let check = |text: &str| {
        let mut mac = Hmac::<sha2::Sha256>::new_from_slice(secret.as_ref().unwrap()).unwrap();
        mac.update(text.as_bytes());
        mac.verify_slice(&signature)
    };
    assert!(check(&signed).is_ok());
    assert!(check(&signed.replace("42", "43")).is_err());
}

/// Many targets refuse a message that they do not know, and log it.
#[tokio::test]
async fn a_code_can_be_returned_even_if_the_target_refused_it() {
    let server = TestServer::start().await;
    let url = format!("{}/dev/inbox/strict?status=404", server.url);
    let post = async |path: &str, body: Value| {
        let request = server.request(Method::POST, path).json(&body);
        request.send().await.unwrap()
    };
    let refused = post("/targets", json!({ "Url": url })).await;
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    let message = refused.text().await.unwrap();
    assert!(message.contains("404"), "{message}");
    assert!(message.contains("can still be returned"), "{message}");

    let inbox = server.inbox().await;
    let sent: Value = serde_json::from_str(inbox[0]["Body"].as_str().unwrap()).unwrap();
    let body = json!({ "Url": url, "Code": sent["Code"] });
    let confirmed = post("/targets/confirm", body).await;
    assert_eq!(confirmed.status(), StatusCode::OK);

    // Development mode does not limit how many codes a host gets.
    for _ in 0..30 {
        let again = post("/targets", json!({ "Url": format!("{url}&a") })).await;
        assert_eq!(again.status(), StatusCode::BAD_REQUEST);
    }
}

/// The target accepts connections and never answers.
#[tokio::test]
async fn a_tenant_can_wait_for_a_few_codes_at_once() {
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}/", silent.local_addr().unwrap());
    let server = TestServer::start().await;
    let register = async || {
        let request = server.request(Method::POST, "/targets");
        let response = request.json(&json!({ "Url": url })).send().await.unwrap();
        let status = response.status();
        (status, response.text().await.unwrap())
    };
    let answers = futures_util::future::join_all((0..6).map(|_| register())).await;
    let with = |status| answers.iter().filter(move |answer| answer.0 == status);
    assert_eq!(with(StatusCode::TOO_MANY_REQUESTS).count(), 1);
    // Two calls at the same moment can get in each other's way and be told to
    // try again.
    let mut timed_out = with(StatusCode::BAD_REQUEST);
    assert!(timed_out.any(|answer| answer.1.contains("did not answer in time")));
}
