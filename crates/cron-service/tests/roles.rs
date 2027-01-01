//! Runs servers that only take calls of the API beside servers that only send
//! events, on one store.

#![expect(clippy::unwrap_used, reason = "a test fails by panicking")]

use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cron_service::{Role, Server, StartError, dev, table_schema};
use kv::MemoryStore;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};

/// The hash of the key "secret", which is the key of a tenant here.
const HASH: &str = "2bb80d537b1da3e38bd30361aa855686bde0eacd7162fef6a25fe97bf527a25b";

struct Servers {
    client: Client,
    api: Server,
    worker: Server,
}

impl Servers {
    async fn start() -> Self {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let start = async |role| {
            let config = dev::config(0).unwrap().with_role(role);
            Server::start_on(config, store.clone()).await.unwrap()
        };
        let servers = Self {
            client: Client::builder().no_proxy().build().unwrap(),
            api: start(Role::Api).await,
            worker: start(Role::Worker).await,
        };
        let path = format!("/admin/keys/{HASH}");
        let tenant = json!({ "Tenant": "acme" });
        let (status, _) = servers
            .call(&servers.api, Method::PUT, &path, dev::ADMIN_KEY, &tenant)
            .await;
        assert_eq!(status, StatusCode::OK);
        servers
    }

    async fn call(
        &self,
        server: &Server,
        method: Method,
        path: &str,
        key: &str,
        body: &Value,
    ) -> (StatusCode, String) {
        let url = format!("http://{}{path}", server.address());
        let request = self.client.request(method, url).bearer_auth(key);
        let response = request.json(body).send().await.unwrap();
        (response.status(), response.text().await.unwrap())
    }

    async fn get(&self, server: &Server, path: &str) -> (StatusCode, String) {
        let url = format!("http://{}{path}", server.address());
        let request = self.client.get(url).bearer_auth("secret");
        let response = request.send().await.unwrap();
        (response.status(), response.text().await.unwrap())
    }
}

#[tokio::test]
async fn one_server_takes_calls_and_another_sends_the_events() {
    let servers = Servers::start().await;
    let target = dev::start(0).await.unwrap();
    let time = jiff::Timestamp::now().strftime("at(%Y-%m-%dT%H:%M:00)");
    let schedule = json!({
        "ScheduleExpression": time.to_string(),
        "Target": { "Url": format!("http://{}/dev/inbox/a", target.address()) },
    });
    let (status, answer) = servers
        .call(
            &servers.api,
            Method::POST,
            "/schedules/a",
            "secret",
            &schedule,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    let started = Instant::now();
    loop {
        let (_, answer) = servers.get(&servers.api, "/schedules/a").await;
        let schedule: Value = serde_json::from_str(&answer).unwrap();
        if schedule["State"] == "DELIVERED" {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(20), "{answer}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let (_, of_api) = servers.get(&servers.api, "/metrics").await;
    let (_, of_worker) = servers.get(&servers.worker, "/metrics").await;
    // If the other server were one of those that divide the shards, each would
    // have about half of them.
    assert!(of_api.contains("cron_shards_held 0"), "{of_api}");
    assert!(of_worker.contains("cron_shards_held 256"), "{of_worker}");
    let sent = r#"cron_attempts_total{outcome="delivered"} 1"#;
    assert!(!of_api.contains(sent) && of_worker.contains(sent));
}

/// A caller who reaches such a server by mistake has to try again. After a 404, it
/// would believe that the schedule does not exist.
#[tokio::test]
async fn a_server_that_only_sends_events_says_that_it_has_no_api() {
    let servers = Servers::start().await;
    for server in [&servers.api, &servers.worker] {
        let (status, _) = servers.get(server, "/health").await;
        assert_eq!(status, StatusCode::OK);
    }
    for path in ["/schedules/a", "/schedules", "/admin/hosts"] {
        let (status, answer) = servers.get(&servers.worker, path).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(answer.contains("SERVER_BUSY"), "{answer}");
    }
}

#[tokio::test]
async fn a_part_that_is_left_out_has_not_failed() {
    let mut servers = Servers::start().await;
    for server in [&mut servers.api, &mut servers.worker] {
        let failed = tokio::time::timeout(Duration::from_millis(50), server.failed());
        assert!(failed.await.is_err());
    }
    servers.api.stop().await;
    servers.worker.stop().await;
}

#[test]
fn the_program_has_an_option_for_the_role() {
    let file = concat!(env!("CARGO_TARGET_TMPDIR"), "/roles.toml");
    let config = format!(
        r#"
        listen = "127.0.0.1:0"
        admin_keys = ["{HASH}"]
        signing_keys = ["{HASH}"]
        store = {{ kind = "memory" }}
        "#
    );
    std::fs::write(file, config).unwrap();
    for role in ["api", "worker"] {
        let mut program = Command::new(env!("CARGO_BIN_EXE_cron-service"));
        program.args(["serve", "--config", file, "--only", role]);
        let output = program.output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        let text = String::from_utf8(output.stderr).unwrap();
        assert!(text.contains("does only one of the two"), "{text}");
    }
}

/// The events would be accepted, and nobody would ever send them.
#[tokio::test]
async fn a_server_with_one_role_does_not_start_with_a_store_of_its_own() {
    for role in [Role::Api, Role::Worker] {
        let config = dev::config(0).unwrap().with_role(role);
        let error = Server::start(config).await.err();
        assert!(matches!(error, Some(StartError::StoreNotShared)));
    }
}
