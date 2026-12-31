//! Checks what callers cannot do: reach the network of the service through a
//! URL, or the schedules of another tenant.
//!
//! The servers have the settings of a production server, apart from the store.

#![expect(
    clippy::panic,
    clippy::unwrap_used,
    reason = "a test fails by panicking"
)]

use std::io::ErrorKind;
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

use cron_service::{Config, Server};
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};

const ADMIN: &str = "secret";
/// The hash of the key "secret".
const ADMIN_HASH: &str = "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";
/// API keys, their hashes and the tenants that they are for.
const ACME: (&str, &str) = (
    "acme-key",
    "afacab3575137afa4e00d9cbcafcb14c9ae25f779d964eb0ea5b2c4eb5dfd163",
);
const GLOBEX: (&str, &str) = (
    "globex-key",
    "f2a455b59b858a04c51108416af2042203cb6ac35fa4141fba4148bc856e78d4",
);

struct TestServer {
    _server: Server,
    url: String,
    client: Client,
}

impl TestServer {
    async fn start() -> Self {
        Self::start_with("require_registered_targets = false").await
    }

    async fn start_with(delivery_settings: &str) -> Self {
        let config = Config::parse(&format!(
            r#"
            listen = "127.0.0.1:0"
            admin_keys = ["{ADMIN_HASH}"]
            signing_keys = ["{ADMIN_HASH}"]
            store = {{ kind = "memory" }}
            delivery = {{ {delivery_settings} }}
            "#
        ));
        let server = Server::start(config.unwrap()).await.unwrap();
        let server = Self {
            url: format!("http://{}", server.address()),
            client: Client::builder().no_proxy().build().unwrap(),
            _server: server,
        };
        for ((_, hash), tenant) in [(ACME, "acme"), (GLOBEX, "globex")] {
            let path = format!("/admin/keys/{hash}");
            let body = json!({ "Tenant": tenant });
            let (status, _) = server.call(ADMIN, Method::PUT, &path, Some(&body)).await;
            assert_eq!(status, StatusCode::OK);
        }
        server
    }

    async fn call(
        &self,
        key: &str,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> (StatusCode, Value) {
        let mut request = self
            .client
            .request(method, format!("{}{path}", self.url))
            .bearer_auth(key);
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await.unwrap();
        let status = response.status();
        let text = response.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or_default())
    }
}

/// A schedule that is due at once and is attempted once.
fn body(url: &str, input: &str) -> Value {
    let this_minute = jiff::Timestamp::now().strftime("at(%Y-%m-%dT%H:%M:00)");
    json!({
        "ScheduleExpression": this_minute.to_string(),
        "FlexibleTimeWindow": { "Mode": "OFF" },
        "Target": {
            "Url": url,
            "Input": input,
            "RetryPolicy": { "MaximumRetryAttempts": 0 }
        }
    })
}

/// For schedules that must not run during a test.
fn in_days(days: u64) -> String {
    let time = jiff::Timestamp::now() + Duration::from_secs(24 * 60 * 60 * days);
    time.strftime("%Y-%m-%dT00:00:00").to_string()
}

/// Whether somebody has connected since the last call.
fn was_reached(listener: &TcpListener) -> bool {
    match listener.accept() {
        Ok(_) => true,
        Err(error) if error.kind() == ErrorKind::WouldBlock => false,
        Err(error) => panic!("{error}"),
    }
}

/// Something listens on this machine, as an internal service would. No URL leads
/// there, however it is written.
#[tokio::test]
async fn no_url_leads_into_the_network_of_the_service() {
    let internal = TcpListener::bind("127.0.0.1:0").unwrap();
    internal.set_nonblocking(true).unwrap();
    let address = internal.local_addr().unwrap();
    let port = address.port();
    let server = TestServer::start().await;

    let refused = [
        "127.0.0.1",
        "127.1",
        "127.0.0.1.",
        "0x7f.1",
        "0177.0.0.1",
        "2130706433",
        "0",
        "127\u{3002}0\u{3002}0\u{3002}1",
        "\u{2460}\u{2461}\u{2466}.0.0.1",
        "[::1]",
        "[::ffff:127.0.0.1]",
        "[::127.0.0.1]",
        "[64:ff9b::7f00:1]",
        "169.254.169.254",
        "10.0.0.1",
        "example.com@127.0.0.1",
    ];
    let mut refused: Vec<_> = refused
        .iter()
        .map(|host| format!("https://{host}:{port}/"))
        .collect();
    refused.extend([
        format!("http://localhost:{port}/"),
        format!("http://example.com:{port}/"),
        format!("https:127.0.0.1:{port}"),
        format!("//127.0.0.1:{port}"),
        "file:///etc/passwd".to_owned(),
        "gopher://127.0.0.1/".to_owned(),
    ]);
    let harmless = body("https://example.invalid/", "{}");
    let path = "/schedules/existing";
    let (status, _) = server
        .call(ACME.0, Method::POST, path, Some(&harmless))
        .await;
    assert_eq!(status, StatusCode::OK);
    for url in &refused {
        // Creating and updating go through the same check.
        for (method, path) in [
            (Method::POST, "/schedules/refused"),
            (Method::PUT, "/schedules/existing"),
        ] {
            let body = body(url, "{}");
            let (status, answer) = server.call(ACME.0, method, path, Some(&body)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{url}: {answer}");
        }
    }

    // What a name leads to is only known when the event is sent.
    let names = ["localhost", "LOCALHOST.", "example.com%2f@localhost"];
    let mut accepted = Vec::new();
    for (number, name) in names.iter().enumerate() {
        let path = format!("/schedules/name-{number}");
        let body = body(&format!("https://{name}:{port}/"), "{}");
        let (status, _) = server.call(ACME.0, Method::POST, &path, Some(&body)).await;
        if status == StatusCode::OK {
            accepted.push(path);
        }
    }
    assert!(!accepted.is_empty());
    let started = Instant::now();
    for path in accepted {
        let schedule = loop {
            let (_, schedule) = server.call(ACME.0, Method::GET, &path, None).await;
            if schedule["State"] == "FAILED" {
                break schedule;
            }
            assert!(started.elapsed() < Duration::from_secs(30), "{schedule}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let error = schedule["LastError"].as_str().unwrap();
        assert!(error.contains("no public address"), "{error}");
    }

    assert!(!was_reached(&internal));
    // The listener would have noticed.
    let _connection = TcpStream::connect(address).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(was_reached(&internal));
}

/// Two tenants use the same name. Neither sees or changes what the other has.
#[tokio::test]
async fn a_tenant_cannot_reach_the_schedules_of_another() {
    let server = TestServer::start().await;
    let later = |input: &str| {
        let mut body = body("https://example.com/", input);
        body["ScheduleExpression"] = "rate(1 day)".into();
        body["StartDate"] = in_days(300).into();
        body
    };
    let path = "/schedules/invoice";
    for name in ["invoice", "other"] {
        let path = format!("/schedules/{name}");
        let (status, answer) = server
            .call(ACME.0, Method::POST, &path, Some(&later("of acme")))
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
    }

    let update = later("changed");
    for (method, body) in [
        (Method::GET, None),
        (Method::PUT, Some(&update)),
        (Method::DELETE, None),
    ] {
        let (status, answer) = server.call(GLOBEX.0, method.clone(), path, body).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method}: {answer}");
    }
    // A position in the list of one tenant is no way into it for another.
    let first_page = "/schedules?MaxResults=1";
    let (_, page) = server.call(ACME.0, Method::GET, first_page, None).await;
    let token = page["NextToken"].as_str().unwrap();
    for query in [
        "".to_owned(),
        "?State=FAILED".to_owned(),
        format!("?NextToken={token}"),
    ] {
        let list = format!("/schedules{query}");
        let (_, page) = server.call(GLOBEX.0, Method::GET, &list, None).await;
        assert_eq!(page["Schedules"], json!([]), "{query}");
    }
    // The routes of the operator need another key.
    for method in [Method::GET, Method::DELETE] {
        let path = "/admin/tenants/acme/schedules";
        let (status, _) = server.call(GLOBEX.0, method, path, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    // The name is free for the other tenant, and cancelling is, too.
    let own = later("of globex");
    let (status, created) = server.call(GLOBEX.0, Method::POST, path, Some(&own)).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = server.call(GLOBEX.0, Method::DELETE, path, None).await;
    assert_eq!(status, StatusCode::OK);
    let (_, untouched) = server.call(ACME.0, Method::GET, path, None).await;
    assert_eq!(untouched["State"], "SCHEDULED");
    assert_eq!(untouched["Target"]["Input"], "of acme");
    assert_ne!(untouched["EventId"], created["EventId"]);
}

#[tokio::test]
async fn an_operator_decides_which_hosts_can_be_used() {
    let server = TestServer::start_with("require_registered_targets = false").await;
    let strict = TestServer::start_with("only_allowed_hosts = true").await;
    let set = async |server: &TestServer, host: &str, access: &str| {
        let path = format!("/admin/hosts/{host}");
        let body = json!({ "Access": access });
        let (status, _) = server.call(ADMIN, Method::PUT, &path, Some(&body)).await;
        status
    };
    let create = async |server: &TestServer, name: &str, host: &str| {
        let mut body = body(&format!("https://{host}/"), "{}");
        body["ScheduleExpression"] = "rate(1 day)".into();
        body["StartDate"] = in_days(300).into();
        let path = format!("/schedules/{name}");
        let (status, _) = server.call(ACME.0, Method::POST, &path, Some(&body)).await;
        status
    };
    let (ok, refused) = (StatusCode::OK, StatusCode::BAD_REQUEST);

    assert_eq!(set(&server, "Example.COM", "BLOCKED").await, ok);
    assert_eq!(set(&server, "ok.example.com", "ALLOWED").await, ok);
    assert_eq!(create(&server, "a", "example.com").await, refused);
    assert_eq!(create(&server, "a", "EXAMPLE.com.:8443").await, refused);
    assert_eq!(create(&server, "a", "hooks.example.com").await, refused);
    assert_eq!(create(&server, "b", "ok.example.com").await, ok);
    assert_eq!(create(&server, "c", "example.org").await, ok);
    let (_, list) = server.call(ADMIN, Method::GET, "/admin/hosts", None).await;
    let hosts = list["Hosts"].as_array().unwrap();
    let hosts: Vec<_> = hosts.iter().map(|h| (&h["Host"], &h["Access"])).collect();
    assert_eq!(
        json!(hosts),
        json!([["example.com", "BLOCKED"], ["ok.example.com", "ALLOWED"]])
    );
    let path = "/admin/hosts/example.com";
    let (status, _) = server.call(ADMIN, Method::DELETE, path, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(create(&server, "a", "example.com").await, ok);

    // With the other setting, a host needs a rule. A rule is still no way into
    // the network of the service.
    assert_eq!(create(&strict, "a", "example.com").await, refused);
    assert_eq!(set(&strict, "example.com", "ALLOWED").await, ok);
    assert_eq!(create(&strict, "a", "example.com").await, ok);
    assert_eq!(set(&strict, "127.0.0.1", "ALLOWED").await, ok);
    assert_eq!(create(&strict, "b", "127.0.0.1").await, refused);

    // Only for operators, and only for hosts.
    let body = json!({ "Access": "ALLOWED" });
    let (status, _) = server.call(ACME.0, Method::PUT, path, Some(&body)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(set(&server, "*.example.com", "BLOCKED").await, refused);
    assert_eq!(set(&server, "example.com", "SOMETIMES").await, refused);
}

/// A target that keeps the codes it gets.
async fn serve_target() -> (String, tokio::sync::mpsc::Receiver<Value>) {
    let (sender, received) = tokio::sync::mpsc::channel(10);
    let hook = axum::routing::post(async move |body: String| {
        sender
            .send(serde_json::from_str(&body).unwrap())
            .await
            .unwrap();
    });
    let router = axum::Router::new().route("/hooks/{*path}", hook.clone());
    let router = router.route("/hooks", hook);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await });
    (url, received)
}

/// The target is on this machine, so the addresses are not checked here.
#[tokio::test]
async fn events_go_only_to_targets_that_the_tenant_has_confirmed() {
    let server = TestServer::start_with("allow_any_address = true").await;
    let (origin, mut received) = serve_target().await;
    let hooks = format!("{origin}/hooks");
    let post = async |key: &str, path: &str, body: Value| {
        server.call(key, Method::POST, path, Some(&body)).await
    };
    let create = async |key: &str, name: &str, url: &str| {
        let path = format!("/schedules/{name}");
        let mut body = body(url, "{}");
        body["ScheduleExpression"] = "rate(1 day)".into();
        body["StartDate"] = in_days(300).into();
        post(key, &path, body).await
    };
    let (ok, refused) = (StatusCode::OK, StatusCode::BAD_REQUEST);

    let (status, answer) = create(ACME.0, "a", &hooks).await;
    assert_eq!(status, refused);
    let message = answer["Message"].as_str().unwrap();
    assert!(message.contains("POST /targets"), "{message}");

    // The code arrives at the target and is not in the answer.
    let (status, target) = post(ACME.0, "/targets", json!({ "Url": hooks })).await;
    assert_eq!((status, &target["State"]), (ok, &json!("PENDING")));
    let message = received.recv().await.unwrap();
    let text = message["Message"].as_str().unwrap();
    assert!(text.contains("return the code with POST /targets/confirm."));
    let code = message["Code"].clone();
    assert!(!target.to_string().contains(code.as_str().unwrap()));
    assert_eq!(create(ACME.0, "a", &hooks).await.0, refused);

    let confirm = async |key: &str, code: &Value| {
        let body = json!({ "Url": hooks, "Code": code });
        post(key, "/targets/confirm", body).await
    };
    let (status, answer) = confirm(ACME.0, &json!("0")).await;
    assert_eq!(status, refused);
    let message = "the code is wrong or has run out; POST /targets sends a new one";
    assert_eq!(answer["Message"], message);
    // The code is for one tenant only.
    assert_eq!(confirm(GLOBEX.0, &code).await.0, refused);
    let (status, target) = confirm(ACME.0, &code).await;
    assert_eq!((status, &target["State"]), (ok, &json!("CONFIRMED")));
    assert_eq!(confirm(ACME.0, &code).await.0, ok);

    assert_eq!(create(ACME.0, "a", &hooks).await.0, ok);
    assert_eq!(create(ACME.0, "b", &format!("{hooks}/b?c=1")).await.0, ok);
    assert_eq!(
        create(ACME.0, "c", &format!("{origin}/other")).await.0,
        refused
    );
    assert_eq!(create(GLOBEX.0, "a", &hooks).await.0, refused);
    // An update cannot lead to another target either.
    let other = body(&format!("{origin}/other"), "{}");
    let (status, _) = server
        .call(ACME.0, Method::PUT, "/schedules/a", Some(&other))
        .await;
    assert_eq!(status, refused);

    // Nothing is sent to a target that is confirmed.
    post(ACME.0, "/targets", json!({ "Url": hooks })).await;
    assert!(received.try_recv().is_err());
    // A code that does not arrive is reported.
    let nowhere = json!({ "Url": format!("{origin}/other") });
    let (status, answer) = post(ACME.0, "/targets", nowhere).await;
    assert_eq!(status, refused);
    assert!(answer["Message"].as_str().unwrap().contains("404"));

    let (_, list) = server.call(ACME.0, Method::GET, "/targets", None).await;
    let list = list["Targets"].as_array().unwrap();
    let states: Vec<_> = list.iter().map(|target| &target["State"]).collect();
    assert_eq!(json!(states), json!(["CONFIRMED", "PENDING"]));
    let path = format!("/targets?Url={hooks}");
    let (status, _) = server.call(ACME.0, Method::DELETE, &path, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(create(ACME.0, "d", &hooks).await.0, refused);

    // What the operator allows needs no proof.
    let allow = json!({ "Access": "ALLOWED" });
    let rule = "/admin/hosts/127.0.0.1";
    server.call(ADMIN, Method::PUT, rule, Some(&allow)).await;
    assert_eq!(create(GLOBEX.0, "a", &hooks).await.0, ok);
}

/// A call whose answer was lost has to be repeatable, whatever has happened to
/// the target since.
#[tokio::test]
async fn a_call_can_be_repeated_after_its_target_was_removed() {
    let server = TestServer::start_with("allow_any_address = true").await;
    let (origin, mut received) = serve_target().await;
    let hooks = format!("{origin}/hooks");
    let call = async |method: Method, path: &str, body: &Value| {
        server.call(ACME.0, method, path, Some(body)).await
    };
    call(Method::POST, "/targets", &json!({ "Url": hooks })).await;
    let code = received.recv().await.unwrap()["Code"].clone();
    let confirmation = json!({ "Url": hooks, "Code": code });
    call(Method::POST, "/targets/confirm", &confirmation).await;

    let mut update = body(&hooks, "{}");
    update["ScheduleExpression"] = "rate(1 day)".into();
    update["StartDate"] = in_days(300).into();
    let mut create = update.clone();
    create["ClientToken"] = "t".into();
    let (ok, refused) = (StatusCode::OK, StatusCode::BAD_REQUEST);
    for name in ["created", "updated"] {
        let path = format!("/schedules/{name}");
        assert_eq!(call(Method::POST, &path, &create).await.0, ok);
    }
    update["EndDate"] = in_days(305).into();
    let updated = call(Method::PUT, "/schedules/updated", &update).await;
    assert_eq!(updated.0, ok);
    let path = format!("/targets?Url={hooks}");
    server.call(ACME.0, Method::DELETE, &path, None).await;

    let (status, repeated) = call(Method::POST, "/schedules/created", &create).await;
    assert_eq!((status, &repeated["Name"]), (ok, &json!("created")));
    assert_eq!(
        call(Method::PUT, "/schedules/updated", &update).await,
        updated
    );

    // Anything else is new, and needs a target.
    assert_eq!(
        call(Method::POST, "/schedules/new", &create).await.0,
        refused
    );
    for body in [&mut create, &mut update] {
        body["Target"]["Input"] = "other".into();
    }
    assert_eq!(
        call(Method::POST, "/schedules/created", &create).await.0,
        refused
    );
    assert_eq!(
        call(Method::PUT, "/schedules/updated", &update).await.0,
        refused
    );
}

#[tokio::test]
async fn an_answer_says_when_a_host_can_get_another_code() {
    let server = TestServer::start_with("allow_any_address = true").await;
    let (origin, _received) = serve_target().await;
    let register = async || {
        let request = server.client.post(format!("{}/targets", server.url));
        let body = json!({ "Url": format!("{origin}/hooks") });
        let request = request.bearer_auth(ACME.0).json(&body);
        request.send().await.unwrap()
    };
    for _ in 0..5 {
        assert_eq!(register().await.status(), StatusCode::OK);
    }
    let refused = register().await;
    assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(refused.headers()["retry-after"], "60");
}
