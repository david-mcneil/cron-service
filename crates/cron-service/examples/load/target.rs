//! Receives the events, and notes when each of them arrived.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::post;
use tokio::net::TcpListener;

use crate::Error;

const MINUTE: i64 = 60_000;

/// When each event arrived, in milliseconds since 1970. One that is sent again
/// has several.
pub type Received = HashMap<String, Vec<i64>>;

#[derive(Clone)]
pub struct Target {
    received: Arc<Mutex<Received>>,
    answer_time: Duration,
    port: u16,
}

impl Target {
    /// Listens on every address of this machine, at one port.
    pub async fn start(answer_time: Duration) -> Result<Self, Error> {
        let listener = TcpListener::bind("0.0.0.0:0").await?;
        let target = Self {
            received: Arc::default(),
            answer_time,
            port: listener.local_addr()?.port(),
        };
        let app = Router::new()
            .route("/", post(receive))
            .with_state(target.clone());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Ok(target)
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    pub fn forget_all(&self) {
        self.lock().clear();
    }

    pub fn received(&self) -> Received {
        self.lock().clone()
    }

    fn lock(&self) -> MutexGuard<'_, Received> {
        self.received.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

async fn receive(State(target): State<Target>, headers: HeaderMap) -> StatusCode {
    let at = now();
    let id = headers.get("idempotency-key");
    let Some(id) = id.and_then(|id| id.to_str().ok()) else {
        return StatusCode::BAD_REQUEST;
    };
    target.lock().entry(id.to_owned()).or_default().push(at);
    tokio::time::sleep(target.answer_time).await;
    StatusCode::OK
}

fn now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |since| since.as_millis() as i64)
}

/// The first full minute that is at least `lead` away.
pub fn next_minute_after(lead: Duration) -> i64 {
    ((now() + lead.as_millis() as i64) / MINUTE + 1) * MINUTE
}

pub async fn sleep_until(time: i64) {
    let left = u64::try_from(time - now()).unwrap_or(0);
    tokio::time::sleep(Duration::from_millis(left)).await;
}
