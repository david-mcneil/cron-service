//! Development mode: a complete server that needs no configuration, no
//! database and no other service.
//!
//! It keeps schedules in memory, accepts the API key `dev`, delivers to local
//! addresses and reacts faster than a production server. It also includes an
//! inbox, a target that remembers what was delivered to it, so that a test can
//! see the result with the same HTTP client it used to schedule the event:
//!
//! - `POST /dev/inbox/<any path>` receives an event. With `?status=503` it
//!   answers with that status instead of 200, and with `&times=2` it does so
//!   only for the first two attempts.
//! - `GET /dev/inbox` lists the events received, oldest first.
//! - `DELETE /dev/inbox` empties the inbox.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderName, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};

use crate::api::hash_key;
use crate::clock::{Clock, SystemClock};
use crate::config::{Config, ConfigError};
use crate::delivery::{IDEMPOTENCY_KEY, SCHEDULE_ATTEMPT, SCHEDULE_NAME};
use crate::server::{Server, StartError};

/// The API key that development mode accepts.
pub const API_KEY: &str = "dev";

/// The inbox drops its oldest events beyond this number.
const INBOX_SIZE: usize = 1000;

/// Starts a development server on this machine's loopback address. Port 0
/// picks a free port, so that tests can run side by side.
pub async fn start(port: u16) -> Result<Server, StartError> {
    Server::start_with(config(port)?, inbox_routes()).await
}

/// The configuration of a development server.
pub fn config(port: u16) -> Result<Config, ConfigError> {
    let hash = hash_key(API_KEY).map(|byte| format!("{byte:02x}")).concat();
    // Tests may create schedules as fast as they can.
    Config::parse(&format!(
        r#"
        listen = "127.0.0.1:{port}"
        store = {{ kind = "memory" }}
        api_keys = [{{ tenant = "dev", sha256 = "{hash}" }}]
        api = {{ requests_per_second = 100000.0, burst = 100000 }}
        delivery = {{ allow_any_address = true }}
        dispatcher = {{ poll_interval_ms = 50 }}
        "#
    ))
}

#[derive(Clone, Default)]
struct Inbox(Arc<Mutex<VecDeque<ReceivedEvent>>>);

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
struct ReceivedEvent {
    path: String,
    schedule_name: Option<String>,
    event_id: Option<String>,
    attempt: Option<u32>,
    received_time: String,
    /// The status that the inbox answered with.
    status: u16,
    body: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InboxAnswer {
    status: Option<u16>,
    times: Option<u32>,
}

impl Inbox {
    fn lock(&self) -> MutexGuard<'_, VecDeque<ReceivedEvent>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn inbox_routes() -> Router {
    Router::new()
        .route("/dev/inbox", get(list_events).delete(clear_events))
        .route("/dev/inbox/{*path}", post(receive_event))
        .with_state(Inbox::default())
}

async fn receive_event(
    State(inbox): State<Inbox>,
    Path(path): Path<String>,
    Query(answer): Query<InboxAnswer>,
    headers: HeaderMap,
    body: String,
) -> StatusCode {
    let header = |name: HeaderName| {
        let value = headers.get(name)?.to_str().ok()?;
        Some(value.to_owned())
    };
    let attempt = header(SCHEDULE_ATTEMPT).and_then(|value| value.parse().ok());
    let still_failing = answer
        .times
        .is_none_or(|times| attempt.unwrap_or(1) <= times);
    let status = answer
        .status
        .filter(|_| still_failing)
        .and_then(|status| StatusCode::from_u16(status).ok())
        .unwrap_or(StatusCode::OK);

    let mut events = inbox.lock();
    if events.len() == INBOX_SIZE {
        events.pop_front();
    }
    events.push_back(ReceivedEvent {
        path,
        schedule_name: header(SCHEDULE_NAME),
        event_id: header(IDEMPOTENCY_KEY),
        attempt,
        received_time: SystemClock.now().to_string(),
        status: status.as_u16(),
        body,
    });
    status
}

async fn list_events(State(inbox): State<Inbox>) -> Json<Vec<ReceivedEvent>> {
    Json(inbox.lock().iter().cloned().collect())
}

async fn clear_events(State(inbox): State<Inbox>) -> StatusCode {
    inbox.lock().clear();
    StatusCode::NO_CONTENT
}
