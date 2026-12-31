//! Plays the targets that the servers of the page send events to.
//!
//! No request leaves the page. The page chooses how each host behaves, and gets to
//! see every request with its outcome.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::StatusCode;
use cron_service::try_it::{DeliveryError, HeldSlots, OutgoingRequest, SendRequest};
use serde::{Deserialize, Serialize};

use crate::happenings::{Happening, Happenings};

/// How long a server waits for a target. The same as `delivery.timeout_ms` is by
/// default.
const TIMEOUT: Duration = Duration::from_secs(10);

/// What the requests to one host lead to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetBehaviour {
    /// Answers with this status after so many milliseconds.
    Answers { status: u16, after_ms: u64 },
    /// Takes the request and never answers.
    IsSilent,
    /// There is nothing that listens.
    IsDown,
}

impl Default for TargetBehaviour {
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
    behaviours: Mutex<HashMap<String, TargetBehaviour>>,
    happenings: Arc<Happenings>,
}

impl Targets {
    pub fn new(happenings: Arc<Happenings>) -> Self {
        Self {
            behaviours: Mutex::default(),
            happenings,
        }
    }

    pub fn set_behaviour(&self, host: String, behaviour: TargetBehaviour) {
        let mut behaviours = self
            .behaviours
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        behaviours.insert(host, behaviour);
    }

    fn behaviour_of(&self, host: &str) -> TargetBehaviour {
        let behaviours = self
            .behaviours
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        behaviours.get(host).copied().unwrap_or_default()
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
        let (outcome, result) = match self.targets.behaviour_of(&host) {
            TargetBehaviour::Answers { status, after_ms }
                if Duration::from_millis(after_ms) < TIMEOUT =>
            {
                tokio::time::sleep(Duration::from_millis(after_ms)).await;
                let code = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
                (Outcome::Status(code.as_u16()), Ok(code))
            }
            TargetBehaviour::Answers { .. } | TargetBehaviour::IsSilent => {
                tokio::time::sleep(TIMEOUT).await;
                let result = unanswered("the target did not answer in time");
                (Outcome::TimedOut, result)
            }
            TargetBehaviour::IsDown => {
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
