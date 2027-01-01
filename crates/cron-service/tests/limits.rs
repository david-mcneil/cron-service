//! Checks that a server refuses calls to its API once it is at its limits, and
//! still answers the others.

#![expect(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::sync::Arc;
use std::time::Duration;

use cron_service::{Config, Server, table_schema};
use kv::{
    Attributes, Changes, Condition, IndexPage, IndexQuery, Key, KvError, KvStore, MemoryStore,
    Page, PartitionQuery, StoredItem, Version,
};
use reqwest::{Client, Method, StatusCode};
use tokio::sync::Semaphore;

/// The hash of the key "secret", which is the admin key and also the key of
/// the tenant "acme".
const HASH: &str = "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";

async fn start(api_settings: &str) -> (Server, String) {
    let store = MemoryStore::new(table_schema("test"));
    start_on(api_settings, Arc::new(store)).await
}

async fn start_on(api_settings: &str, store: Arc<dyn KvStore>) -> (Server, String) {
    let config = Config::parse(&format!(
        r#"
        listen = "127.0.0.1:0"
        admin_keys = ["{HASH}"]
        signing_keys = ["{HASH}"]
        api = {{ {api_settings} }}
        store = {{ kind = "memory" }}
        delivery = {{ require_registered_targets = false }}
        "#
    ))
    .unwrap();
    let server = Server::start_on(config, store).await.unwrap();
    let url = format!("http://{}", server.address());
    let client = Client::builder().no_proxy().build().unwrap();
    let added = client
        .put(format!("{url}/admin/keys/{HASH}"))
        .bearer_auth("secret")
        .body(r#"{"Tenant":"acme"}"#)
        .send();
    assert_eq!(added.await.unwrap().status(), StatusCode::OK);
    (server, format!("{url}/schedules/a"))
}

#[tokio::test]
async fn a_tenant_over_its_rate_is_turned_away() {
    let (_server, url) = start("requests_per_second = 0.001, burst = 2").await;
    let client = Client::builder().no_proxy().build().unwrap();
    let mut statuses = Vec::new();
    for _ in 0..3 {
        let response = client.get(&url).bearer_auth("secret").send().await.unwrap();
        let retry_after = response.headers().contains_key("retry-after");
        statuses.push((response.status(), retry_after));
    }
    assert_eq!(
        statuses,
        [
            (StatusCode::NOT_FOUND, false),
            (StatusCode::NOT_FOUND, false),
            (StatusCode::TOO_MANY_REQUESTS, true),
        ]
    );
}

#[tokio::test]
async fn a_tenant_learns_that_its_schedules_have_too_many_runs() {
    let (_server, url) = start("max_runs_per_day = 1").await;
    let client = Client::builder().no_proxy().build().unwrap();
    let body = serde_json::json!({
        "ScheduleExpression": "rate(1 day)",
        "FlexibleTimeWindow": { "Mode": "OFF" },
        "Target": { "Url": "https://example.com/", "Input": "x" }
    });
    let create = async |url: &str| {
        let request = client.post(url).bearer_auth("secret").json(&body);
        request.send().await.unwrap()
    };
    assert_eq!(create(&url).await.status(), StatusCode::OK);
    let refused = create(&format!("{url}b")).await;
    assert_eq!(refused.status(), StatusCode::BAD_REQUEST);
    let error: serde_json::Value = refused.json().await.unwrap();
    assert_eq!(error["Reason"], "TOO_MANY_SCHEDULES");
    let message = error["Message"].as_str().unwrap();
    assert!(message.contains("about 1 runs a day"), "{message}");
}

/// A list call costs up to one read for each result.
#[tokio::test]
async fn a_long_list_counts_as_several_requests() {
    let (_server, url) = start("requests_per_second = 0.001, burst = 12").await;
    let client = Client::builder().no_proxy().build().unwrap();
    let list = url.strip_suffix("/a").unwrap();
    let admin = format!(
        "{}/admin/tenants/acme/schedules",
        list.strip_suffix("/schedules").unwrap()
    );
    let status = async |url: String| {
        let response = client.get(url).bearer_auth("secret").send().await;
        response.unwrap().status()
    };
    // An operator does not use up what the tenant may do.
    assert_eq!(
        status(format!("{admin}?MaxResults=100")).await,
        StatusCode::OK
    );
    // These count as ten requests, one and one.
    for limit in [100, 10, 1] {
        let answer = status(format!("{list}?MaxResults={limit}")).await;
        assert_eq!(answer, StatusCode::OK, "{limit}");
    }
    let answer = status(format!("{list}?MaxResults=1")).await;
    assert_eq!(answer, StatusCode::TOO_MANY_REQUESTS);
}

/// Storing one costs as much as storing many small ones.
#[tokio::test]
async fn a_large_input_counts_as_several_requests() {
    let (_server, url) = start("requests_per_second = 0.001, burst = 18").await;
    let client = Client::builder().no_proxy().build().unwrap();
    let mut statuses = Vec::new();
    // These count as eight requests, eight, one, one and one.
    for (method, kilobytes) in [
        (Method::POST, 64),
        (Method::PUT, 64),
        (Method::PUT, 8),
        (Method::PUT, 0),
        (Method::PUT, 0),
    ] {
        let body = serde_json::json!({
            "ScheduleExpression": "rate(1 day)",
            "StartDate": in_an_hour(),
            "FlexibleTimeWindow": { "Mode": "OFF" },
            "Target": { "Url": "https://example.com/", "Input": "x".repeat(kilobytes * 1024) }
        });
        let request = client.request(method, &url).bearer_auth("secret");
        let response = request.json(&body).send().await.unwrap();
        statuses.push(response.status().as_u16());
    }
    assert_eq!(statuses, [200, 200, 200, 200, 429]);
}

fn in_an_hour() -> String {
    let time = jiff::Timestamp::now() + Duration::from_secs(60 * 60);
    time.strftime("%Y-%m-%dT%H:%M:00").to_string()
}

/// Escaping can make a body six times as long as the input in it.
#[tokio::test]
async fn the_largest_input_fits_however_it_is_escaped() {
    let (_server, url) = start("").await;
    let client = Client::builder().no_proxy().build().unwrap();
    let input = "\u{1}".repeat(64 * 1024);
    let body = serde_json::json!({
        "ScheduleExpression": "at(2000-01-01T00:00:00)",
        "FlexibleTimeWindow": { "Mode": "OFF" },
        "Target": { "Url": "https://example.com/", "Input": input }
    });
    let request = client.post(&url).bearer_auth("secret").json(&body);
    let response = request.send().await.unwrap();
    // It was read and understood, and refused for its time.
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert!(response.text().await.unwrap().contains("in the past"));
}

/// A `ClientToken` in the URL would otherwise be ignored, and a repeated call would
/// not be recognized.
#[tokio::test]
async fn a_query_that_a_call_does_not_take_is_an_error() {
    let (_server, url) = start("").await;
    let client = Client::builder().no_proxy().build().unwrap();
    let base = url.strip_suffix("/schedules/a").unwrap();
    let hash = format!("/admin/keys/{HASH}");
    for (path, methods) in [
        ("/schedules/a", "POST PUT GET DELETE"),
        ("/targets", "POST GET"),
        ("/targets/confirm", "POST"),
        (&hash, "PUT GET DELETE"),
        ("/admin/hosts", "GET"),
        ("/admin/hosts/example.com", "PUT DELETE"),
    ] {
        for method in methods.split(' ') {
            let method: Method = method.parse().unwrap();
            let request = client.request(method.clone(), format!("{base}{path}?ClientToken=a"));
            let response = request.bearer_auth("secret").send().await.unwrap();
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "{method} {path}"
            );
            let text = response.text().await.unwrap();
            assert!(
                text.contains("no query parameters"),
                "{method} {path}: {text}"
            );
        }
    }
}

#[tokio::test]
async fn a_badly_encoded_name_gets_a_json_error() {
    let (_server, url) = start("").await;
    let client = Client::builder().no_proxy().build().unwrap();
    let request = client.get(format!("{url}%FF")).bearer_auth("secret");
    let response = request.send().await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["Reason"], "INVALID_REQUEST");
}

/// Starts a request whose body never arrives.
async fn send_half(server: &Server, line: &str) -> tokio::net::TcpStream {
    use tokio::io::AsyncWriteExt;

    let stream = tokio::net::TcpStream::connect(server.address()).await;
    let mut stream = stream.unwrap();
    let head = format!(
        "{line} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer secret\r\ncontent-length: 10\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    stream
}

#[tokio::test]
async fn a_full_server_sheds_load_and_stays_healthy() {
    use tokio::io::AsyncReadExt;

    let limits = "max_concurrent_requests = 2, max_concurrent_requests_per_tenant = 1";
    let (server, url) = start(&format!("{limits}, request_timeout_ms = 1500")).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let get = async |url: String| {
        let request = client.get(url).bearer_auth("secret");
        request.send().await.unwrap().status()
    };
    let as_operator = format!("http://{}/admin/keys/{HASH}", server.address());
    let mut slow = send_half(&server, "POST /schedules/a").await;
    // The tenant is at its limit, and nobody else is.
    assert_eq!(get(url.clone()).await, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(get(as_operator.clone()).await, StatusCode::OK);

    // Another slow request holds the last slot.
    let _slow = send_half(&server, &format!("PUT /admin/keys/{HASH}")).await;
    assert_eq!(get(as_operator).await, StatusCode::SERVICE_UNAVAILABLE);
    let health = format!("http://{}/health", server.address());
    assert_eq!(get(health).await, StatusCode::OK);

    // The first one runs into its time limit, which frees its slots.
    let mut answer = [0; 12];
    slow.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"HTTP/1.1 503");
    assert_eq!(get(url).await, StatusCode::NOT_FOUND);
}

/// Tests against it can make many requests at once, all for the same tenant.
#[tokio::test]
async fn development_mode_takes_many_requests_at_once() {
    use tokio::io::AsyncWriteExt;

    let server = cron_service::dev::start(0).await.unwrap();
    let mut unfinished = Vec::new();
    for _ in 0..300 {
        let stream = tokio::net::TcpStream::connect(server.address()).await;
        let mut stream = stream.unwrap();
        let head = "POST /schedules/a HTTP/1.1\r\nhost: x\r\nauthorization: Bearer dev\r\n\
                    content-length: 10\r\n\r\n";
        stream.write_all(head.as_bytes()).await.unwrap();
        unfinished.push(stream);
    }
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let client = Client::builder().no_proxy().build().unwrap();
    let url = format!("http://{}/schedules/a", server.address());
    let answer = client.get(url).bearer_auth("dev").send().await.unwrap();
    assert_eq!(answer.status(), StatusCode::NOT_FOUND);
}

/// Clients and load balancers use a connection again. One that closes without
/// notice makes the next request on it fail, whoever sent it.
#[tokio::test]
async fn a_refused_request_does_not_cost_the_next_one_its_connection() {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    let (server, _) = start("requests_per_second = 0.001, burst = 1").await;
    let mut stream = BufReader::new(
        tokio::net::TcpStream::connect(server.address())
            .await
            .unwrap(),
    );
    let refused = [
        ("POST /nowhere", "secret", "404"),
        ("PATCH /schedules/a", "wrong", "405"),
        ("POST /health", "secret", "405"),
        ("POST /schedules/a", "wrong", "401"),
        // Takes the only token of the tenant.
        ("GET /schedules/a", "secret", "404"),
        ("POST /schedules/a", "secret", "429"),
        ("GET /health", "secret", "200"),
    ];
    for (request, key, status) in refused {
        let head = format!(
            "{request} HTTP/1.1\r\nhost: x\r\nauthorization: Bearer {key}\r\ncontent-length: 5000\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        // The body takes longer to arrive.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let sent = stream.write_all(&[b'x'; 5000]).await;
        assert!(sent.is_ok(), "{request} {status}: {sent:?}");

        let (mut first, mut length) = (String::new(), 0);
        stream.read_line(&mut first).await.unwrap();
        assert!(first.contains(status), "{request} {status}: {first:?}");
        loop {
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            if let Some(value) = line.strip_prefix("content-length: ") {
                length = value.trim().parse().unwrap();
            }
            if line == "\r\n" {
                break;
            }
        }
        stream.read_exact(&mut vec![0; length]).await.unwrap();
    }
}

/// Nobody waits for the rest of a request that is too large or too slow. The
/// client learns that it needs a new connection.
#[tokio::test]
async fn an_answer_says_when_the_connection_closes() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (server, _) = start("").await;
    for (length, sent) in [(10, 0), (10_000_000, 2_000_000)] {
        let mut stream = tokio::net::TcpStream::connect(server.address())
            .await
            .unwrap();
        let head = format!(
            "POST /schedules/a HTTP/1.1\r\nhost: x\r\nauthorization: Bearer wrong\r\ncontent-length: {length}\r\n\r\n"
        );
        stream.write_all(head.as_bytes()).await.unwrap();
        let (mut read, mut write) = stream.split();
        let mut answer = [0; 1000];
        let body = vec![b'x'; sent];
        // The server may stop reading before all of it has been sent.
        let (count, _) = tokio::join!(read.read(&mut answer), write.write_all(&body));
        let answer = String::from_utf8_lossy(&answer[..count.unwrap()]).into_owned();
        assert!(answer.starts_with("HTTP/1.1 401"), "{answer}");
        assert!(answer.contains("connection: close"), "{answer}");
    }
}

/// A store that keeps every write of a schedule waiting until the test lets it
/// go on. Large inputs are written at once.
struct GatedStore {
    store: MemoryStore,
    gate: Semaphore,
    /// Gets a permit for each write that waits.
    waiting: Semaphore,
}

#[async_trait::async_trait]
impl KvStore for GatedStore {
    async fn put(
        &self,
        key: &Key,
        attributes: Attributes,
        condition: Condition,
    ) -> Result<Version, KvError> {
        if key.sort == "schedule" {
            self.waiting.add_permits(1);
            self.gate.acquire().await.unwrap().forget();
        }
        self.store.put(key, attributes, condition).await
    }

    async fn get(&self, key: &Key) -> Result<Option<StoredItem>, KvError> {
        self.store.get(key).await
    }

    async fn query(&self, query: &PartitionQuery) -> Result<Page, KvError> {
        self.store.query(query).await
    }

    async fn query_index(&self, query: &IndexQuery) -> Result<IndexPage, KvError> {
        self.store.query_index(query).await
    }

    async fn update(
        &self,
        key: &Key,
        changes: Changes,
        version: &Version,
    ) -> Result<Version, KvError> {
        self.store.update(key, changes, version).await
    }

    async fn delete(&self, key: &Key, version: &Version) -> Result<(), KvError> {
        self.store.delete(key, version).await
    }
}

/// Otherwise a tenant could leave a large input in the table with every call
/// that it gives up, and no schedule would refer to it.
#[tokio::test]
async fn a_call_that_was_given_up_still_finishes_its_writes() {
    let store = Arc::new(GatedStore {
        store: MemoryStore::new(table_schema("test")),
        gate: Semaphore::new(0),
        waiting: Semaphore::new(0),
    });
    let limits = "max_concurrent_requests_per_tenant = 1, request_timeout_ms = 1000";
    let (_server, url) = start_on(limits, store.clone()).await;
    let list = url.strip_suffix("/a").unwrap();
    let client = Client::builder().no_proxy().build().unwrap();
    let get = async |name: &str| {
        let request = client.get(format!("{list}/{name}")).bearer_auth("secret");
        request.send().await.unwrap().status()
    };
    let body = serde_json::json!({
        "ScheduleExpression": "rate(1 day)",
        "FlexibleTimeWindow": { "Mode": "OFF" },
        "Target": { "Url": "https://example.com/", "Input": "x".repeat(10_000) }
    });
    for (name, caller_leaves) in [("a", true), ("b", false)] {
        let leaving = Client::builder().no_proxy().build().unwrap();
        let request = leaving.post(format!("{list}/{name}")).bearer_auth("secret");
        let call = tokio::spawn(request.json(&body).send());
        store.waiting.acquire().await.unwrap().forget();
        if caller_leaves {
            call.abort();
            assert!(call.await.unwrap_err().is_cancelled());
            drop(leaving);
            // Until the server has noticed.
            tokio::time::sleep(Duration::from_millis(200)).await;
        } else {
            let answer = call.await.unwrap().unwrap();
            assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        }
        // The call keeps its slot, so this is no way around the limit.
        assert_eq!(get(name).await, StatusCode::TOO_MANY_REQUESTS, "{name}");
        store.gate.add_permits(1);
        let finished = async {
            while get(name).await != StatusCode::OK {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let finished = tokio::time::timeout(Duration::from_secs(10), finished);
        assert!(finished.await.is_ok(), "{name} was not stored");
    }
}
