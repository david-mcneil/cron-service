//! Plays the targets that the servers of the page send events to.
//!
//! No request leaves the page. The page chooses how each host behaves, and gets to
//! see every request with its outcome.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use cron_service::try_it::{DeliveryError, HeldSlots, OutgoingRequest, SendRequest};
use serde::{Deserialize, Serialize};

use crate::happenings::{Happening, Happenings};

/// How long a server waits for a target. The same as `delivery.timeout_ms` is by
/// default.
const TIMEOUT: Duration = Duration::from_secs(5);

/// How long a server waits for a connection, as in production.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// What the requests to one host lead to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetBehavior {
    /// Answers with this status after so many milliseconds.
    Answers { status: u16, after_ms: u64 },
    /// Takes the request and never answers.
    IsSilent,
    /// There is nothing that listens.
    IsDown,
}

impl Default for TargetBehavior {
    fn default() -> Self {
        Self::Answers {
            status: 200,
            after_ms: 150,
        }
    }
}

/// All the hosts that events can go to.
pub struct Targets {
    /// The others behave as by default.
    behaviors: Mutex<HashMap<String, TargetBehavior>>,
    /// Each is a server with a host that it cannot reach.
    broken_ways: Mutex<HashSet<(usize, String)>>,
    happenings: Arc<Happenings>,
}

impl Targets {
    pub fn new(happenings: Arc<Happenings>) -> Self {
        Self {
            behaviors: Mutex::default(),
            broken_ways: Mutex::default(),
            happenings,
        }
    }

    pub fn set_behavior(&self, host: String, behavior: TargetBehavior) {
        let mut behaviors = self
            .behaviors
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        behaviors.insert(host, behavior);
    }

    fn behavior_of(&self, host: &str) -> TargetBehavior {
        let behaviors = self
            .behaviors
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        behaviors.get(host).copied().unwrap_or_default()
    }

    /// Breaks or repairs the network between one server and one host.
    pub fn set_network(&self, server: usize, host: String, works: bool) {
        let broken = self.broken_ways.lock();
        let mut broken = broken.unwrap_or_else(PoisonError::into_inner);
        if works {
            broken.remove(&(server, host));
        } else {
            broken.insert((server, host));
        }
    }

    fn is_reached(&self, server: usize, host: &str) -> bool {
        let broken = self.broken_ways.lock();
        let broken = broken.unwrap_or_else(PoisonError::into_inner);
        !broken.contains(&(server, host.to_owned()))
    }
}

/// How one server reaches the targets.
pub struct Client {
    pub server: usize,
    pub targets: Arc<Targets>,
}

#[async_trait]
impl SendRequest for Client {
    async fn send(
        &self,
        request: OutgoingRequest,
        _slots: HeldSlots,
    ) -> Result<StatusCode, DeliveryError> {
        let host = request.url.host_str().unwrap_or_default().to_owned();
        let happenings = &self.targets.happenings;
        let mut attempt = Attempt {
            id: happenings.next_id(),
            happenings,
            outcome: Outcome::CutOff,
        };
        let headers = request.headers.iter().map(|(name, value)| {
            let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
            (name.to_string(), value)
        });
        happenings.add(Happening::Sent {
            id: attempt.id,
            server: self.server,
            url: request.url.to_string(),
            headers: headers.collect(),
            body: request.body,
        });
        // The texts are the ones that a server in production has for this.
        let unanswered = |message: &str| Err(DeliveryError::Temporary(message.to_owned()));
        let (outcome, result) = match self.targets.behavior_of(&host) {
            _ if !self.targets.is_reached(self.server, &host) => {
                tokio::time::sleep(CONNECT_TIMEOUT).await;
                let result = unanswered("could not connect to the target in time");
                (Outcome::NotReached, result)
            }
            TargetBehavior::Answers { status, after_ms }
                if Duration::from_millis(after_ms) < TIMEOUT =>
            {
                tokio::time::sleep(Duration::from_millis(after_ms)).await;
                let code = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
                (Outcome::Status(code.as_u16()), Ok(code))
            }
            TargetBehavior::Answers { .. } | TargetBehavior::IsSilent => {
                tokio::time::sleep(TIMEOUT).await;
                let result = unanswered("the target did not answer in time");
                (Outcome::TimedOut, result)
            }
            TargetBehavior::IsDown => {
                let result = unanswered("the target refused the connection");
                (Outcome::Refused, result)
            }
        };
        attempt.outcome = outcome;
        result
    }
}

/// How a request to a target ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Status(u16),
    TimedOut,
    Refused,
    /// The network between the server and the target is broken.
    NotReached,
    /// The server was killed while it waited.
    CutOff,
}

/// Reports its end even if the server is killed before.
struct Attempt<'a> {
    id: u64,
    happenings: &'a Happenings,
    outcome: Outcome,
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        self.happenings.add(Happening::Ended {
            id: self.id,
            outcome: self.outcome,
        });
    }
}
