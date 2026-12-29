//! Checks that a server turns work away once it is at its limits.

#![allow(clippy::unwrap_used)]

use cron_service::{Config, Server};
use reqwest::{Client, StatusCode};

/// The hash of the key "secret".
const HASH: &str = "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";

async fn start(api_settings: &str) -> (Server, String) {
    let config = Config::parse(&format!(
        r#"
        listen = "127.0.0.1:0"
        api_keys = [{{ tenant = "acme", sha256 = "{HASH}" }}]
        api = {{ {api_settings} }}
        store = {{ kind = "memory" }}
        "#
    ))
    .unwrap();
    let server = Server::start(config).await.unwrap();
    let url = format!("http://{}/schedules/a", server.address());
    (server, url)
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

#[tokio::test]
async fn a_badly_encoded_name_gets_a_json_error() {
    let (_server, url) = start("").await;
    let client = Client::builder().no_proxy().build().unwrap();
    let request = client.get(format!("{url}%FF")).bearer_auth("secret");
    let response = request.send().await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: serde_json::Value = response.json().await.unwrap();
    assert_eq!(body["Code"], "ValidationException");
}

#[tokio::test]
async fn a_full_server_sheds_load_and_stays_healthy() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (server, url) = start("max_concurrent_requests = 1, request_timeout_ms = 1000").await;
    // A request whose body never arrives holds the only slot.
    let mut slow = tokio::net::TcpStream::connect(server.address())
        .await
        .unwrap();
    slow.write_all(
        b"POST /schedules/a HTTP/1.1\r\nhost: x\r\nauthorization: Bearer secret\r\ncontent-length: 10\r\n\r\n",
    )
    .await
    .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    let client = Client::builder().no_proxy().build().unwrap();
    let get = async |url: String| {
        let request = client.get(url).bearer_auth("secret");
        request.send().await.unwrap().status()
    };
    assert_eq!(get(url.clone()).await, StatusCode::SERVICE_UNAVAILABLE);
    let health = format!("http://{}/health", server.address());
    assert_eq!(get(health).await, StatusCode::OK);

    // The slow request runs into its time limit, which frees the slot.
    let mut answer = [0; 12];
    slow.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"HTTP/1.1 503");
    assert_eq!(get(url).await, StatusCode::NOT_FOUND);
}
