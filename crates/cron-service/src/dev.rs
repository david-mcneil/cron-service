//! Development mode: a complete server that needs no configuration, no
//! database and no other service.
//!
//! It keeps schedules in memory, accepts the API key `dev` and the admin
//! key `admin`, delivers to local addresses and reacts faster than a production
//! server. It also includes an inbox, a target that remembers what was delivered
//! to it, so that a test can see the result with the same HTTP client it used to
//! schedule the event:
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

use crate::clock::{Clock, SystemClock};
use crate::config::{Config, ConfigError};
use crate::delivery::{IDEMPOTENCY_KEY, SCHEDULE_ATTEMPT, SCHEDULE_NAME, SCHEDULE_TIME};
use crate::domain::{KeyHash, Name};
use crate::server::{Extras, Server, StartError};

/// The API key that development mode accepts.
pub const API_KEY: &str = "dev";

/// The key for the routes under `/admin`.
pub const ADMIN_KEY: &str = "admin";

/// Is the same everywhere, so that a test can expect a fixed signature.
const SIGNING_KEY: &str = "0000000000000000000000000000000000000000000000000000000000000000";

const TENANT: &str = "dev";

/// The inbox drops its oldest events beyond this number.
const INBOX_SIZE: usize = 1000;

/// Starts a development server on this machine's loopback address. Port 0
/// picks a free port, so that tests can run side by side.
pub async fn start(port: u16) -> Result<Server, StartError> {
    let tenant = Name::try_from(TENANT).ok();
    let extras = Extras {
        routes: inbox_routes(),
        api_key: tenant.map(|tenant| (KeyHash::of(API_KEY), tenant)),
    };
    Server::start_with(config(port)?, extras).await
}

/// The configuration of a development server.
pub fn config(port: u16) -> Result<Config, ConfigError> {
    let admin_key = KeyHash::of(ADMIN_KEY);
    // Tests may create schedules as fast as they can. There is only one tenant,
    // and it can have a request on each of the 2,000 connections.
    Config::parse(&format!(
        r#"
        listen = "127.0.0.1:{port}"
        store = {{ kind = "memory" }}
        admin_keys = ["{admin_key}"]
        signing_keys = ["{SIGNING_KEY}"]
        delivery = {{ allow_any_address = true, require_registered_targets = false }}
        dispatcher = {{ poll_interval_ms = 50 }}
        [api]
        requests_per_second = 100000.0
        burst = 100000
        max_connections = 2000
        max_concurrent_requests = 2001
        max_concurrent_requests_per_tenant = 2000
        max_unfinished_schedules = 1000000
        max_stored_schedules = 1000000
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
    schedule_time: Option<String>,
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

/// Plays the target of an event. It keeps the event for the user to see, and
/// answers as the URL asks, so that failures and retries can be tried out.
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
        schedule_time: header(SCHEDULE_TIME),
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
