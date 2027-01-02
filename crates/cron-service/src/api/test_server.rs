//! A server for the tests of the whole API. It delivers no events unless a test wants
//! that, so every call to the store comes from a call to the API and can be counted.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::http::{Method, Request, StatusCode};
use kv::MemoryStore;
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

use crate::clock::TokioClock;
use crate::config::Config;
use crate::delivery::{DeliveryError, HeldSlots, OutgoingRequest, SendRequest};
use crate::dispatcher::Dispatcher;
use crate::domain::{KeyHash, Timestamp};
use crate::metrics::Metrics;
use crate::parts::{Outside, Parts};
use crate::random::Random;
use crate::storage::{StorageError, table_schema};
use crate::test_support::name;

/// The settings are the defaults, apart from two schedules for every minute being
/// too many.
const CONFIG: &str = r#"
listen = "127.0.0.1:0"
admin_keys = ["8c6976e5b5410415bde908bd4dee15dfb167a9c873fc4bb8a81f6f2ab448a918"] # Of "admin".
signing_keys = ["0101010101010101010101010101010101010101010101010101010101010101"]
[store]
kind = "memory"
[api]
max_runs_per_day = 2000
"#;

/// When the server starts: Monday, 4 January 2027, 12:00.
pub const NOON: Timestamp = Timestamp::from_millis(1_799_064_000_000);

/// Answers every request to a target.
pub struct Client {
    pub status: Mutex<StatusCode>,
    requests: Mutex<Vec<OutgoingRequest>>,
}

impl Client {
    /// The last request that it got.
    pub fn last(&self) -> OutgoingRequest {
        self.requests.lock().unwrap().last().unwrap().clone()
    }
}

#[async_trait]
impl SendRequest for Client {
    async fn send(
        &self,
        request: OutgoingRequest,
        _slots: HeldSlots,
    ) -> Result<StatusCode, DeliveryError> {
        self.requests.lock().unwrap().push(request);
        Ok(*self.status.lock().unwrap())
    }
}

/// The key "acme" belongs to the tenant with that name, and "admin" to an operator.
pub struct TestServer {
    router: Router,
    dispatcher: Option<Dispatcher>,
    metrics: Metrics,
    pub client: Arc<Client>,
    pub store: Arc<MemoryStore>,
}

pub struct Answer {
    pub status: StatusCode,
    pub body: Bytes,
    /// How many reads and writes the call made.
    pub reads: u64,
    pub writes: u64,
}

impl TestServer {
    pub async fn start() -> Self {
        let store = Arc::new(MemoryStore::new(table_schema("test")));
        let metrics = Metrics::new().unwrap();
        let client = Arc::new(Client {
            status: Mutex::new(StatusCode::OK),
            requests: Mutex::default(),
        });
        let outside = Outside {
            store: store.clone(),
            clock: Arc::new(TokioClock::starting_at(NOON)),
            random: Arc::new(Random::from_seed(1)),
            metrics: metrics.clone(),
        };
        let connect = |_| Ok::<_, StorageError>(client.clone() as Arc<dyn SendRequest>);
        let parts = Parts::new(Config::parse(CONFIG).unwrap(), outside, connect);
        let parts = parts.await.unwrap();
        let added = parts.keys.add(KeyHash::of("acme"), name("acme"));
        added.await.unwrap();
        Self {
            router: parts.router,
            dispatcher: Some(parts.dispatcher),
            metrics,
            client,
            store,
        }
    }

    /// Delivers events from now on.
    pub fn start_dispatcher(&mut self) {
        let dispatcher = self.dispatcher.take().unwrap();
        tokio::spawn(dispatcher.run(CancellationToken::new()));
    }

    /// Makes a call a second after the last one, so that the tenant stays within its
    /// rate.
    pub async fn call(&self, method: Method, path: &str, key: &str, body: Vec<u8>) -> Answer {
        tokio::time::advance(Duration::from_secs(1)).await;
        let request = Request::builder()
            .method(method)
            .uri(path)
            .header("Authorization", format!("Bearer {key}"))
            .body(Body::from(body))
            .unwrap();
        let before = self.store_calls();
        let answer = self.router.clone().oneshot(request).await.unwrap();
        let after = self.store_calls();
        Answer {
            status: answer.status(),
            body: to_bytes(answer.into_body(), usize::MAX).await.unwrap(),
            reads: after.0 - before.0,
            writes: after.1 - before.1,
        }
    }

    /// How many reads and writes there have been.
    fn store_calls(&self) -> (u64, u64) {
        let text = self.metrics.render().unwrap();
        let count = |operations: &[&str]| -> u64 {
            let lines = text.lines().filter(|line| {
                line.starts_with("cron_store_call_seconds_count")
                    && operations
                        .iter()
                        .any(|name| line.contains(&format!("\"{name}\"")))
            });
            let counts = lines.map(|line| line.rsplit(' ').next().unwrap());
            counts.map(|count| count.parse::<u64>().unwrap()).sum()
        };
        (
            count(&["get", "query", "query_index"]),
            count(&["put", "update", "delete"]),
        )
    }
}
