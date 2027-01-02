//! Makes the request that brings an event to its target, and decides what the
//! answer means.
//!
//! The request is the same whoever sends it. Usually that is `http`. A program
//! that runs the service without a network gives this file something else that
//! implements [`SendRequest`], and plays the targets itself.

use std::sync::Arc;

use async_trait::async_trait;
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use serde::de::IgnoredAny;
use url::Url;

use super::{Deliver, DeliveryError, HeldSlots, TargetPolicy};
use crate::clock::Clock;
use crate::domain::{Name, Schedule, Target};
use crate::signing::{Message, Signer, SigningSecret};

pub const IDEMPOTENCY_KEY: HeaderName = HeaderName::from_static("idempotency-key");
pub const SCHEDULE_NAME: HeaderName = HeaderName::from_static("x-schedule-name");
/// The time that the caller asked for, or that the rule of a recurring schedule
/// gives for this run.
pub const SCHEDULE_TIME: HeaderName = HeaderName::from_static("x-schedule-time");
pub const SCHEDULE_ATTEMPT: HeaderName = HeaderName::from_static("x-schedule-attempt");
/// The names of the next three come from the Standard Webhooks specification.
/// This one has the same value as [`IDEMPOTENCY_KEY`].
const WEBHOOK_ID: HeaderName = HeaderName::from_static("webhook-id");
/// When the attempt was made, in seconds. A target can use it to refuse old
/// requests that somebody has recorded and sends again.
const WEBHOOK_TIMESTAMP: HeaderName = HeaderName::from_static("webhook-timestamp");
const WEBHOOK_SIGNATURE: HeaderName = HeaderName::from_static("webhook-signature");

/// A POST request to a target.
#[derive(Debug, Clone)]
pub struct OutgoingRequest {
    pub url: Url,
    pub headers: HeaderMap,
    pub body: String,
}

/// Brings requests to targets. The network is one way to do that.
#[async_trait]
pub trait SendRequest: Send + Sync {
    /// Sends the request once and returns the status of the answer. The error is
    /// for when there was no answer.
    async fn send(
        &self,
        request: OutgoingRequest,
        slots: HeldSlots,
    ) -> Result<StatusCode, DeliveryError>;
}

/// Delivers events as HTTP POST requests. A 2xx answer accepts the event.
pub struct HttpDelivery {
    client: Arc<dyn SendRequest>,
    policy: Arc<TargetPolicy>,
    signer: Arc<Signer>,
    clock: Arc<dyn Clock>,
}

impl HttpDelivery {
    pub fn new(
        client: Arc<dyn SendRequest>,
        policy: Arc<TargetPolicy>,
        signer: Arc<Signer>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            client,
            policy,
            signer,
            clock,
        }
    }

    /// The secrets with which the target at `url` can check what is sent to it.
    pub fn secrets(&self, tenant: &Name, url: &Url) -> Vec<SigningSecret> {
        self.signer.secrets(tenant, url)
    }

    /// Sends a signed request once.
    pub async fn send(
        &self,
        tenant: &Name,
        target: &Target,
        id: &str,
        mut headers: HeaderMap,
        slots: HeldSlots,
    ) -> Result<(), DeliveryError> {
        // The URL was checked when the schedule was created, but the operator
        // may have blocked its host since then. The client checks the addresses
        // of a host name, and does not see URLs that contain an address instead.
        self.policy
            .check_url(&target.url)
            .map_err(|error| DeliveryError::Permanent(error.to_string()))?;

        let message = Message {
            tenant,
            url: &target.url,
            id,
            sent_at: self.clock.now(),
            body: &target.input,
        };
        headers.extend([
            (
                CONTENT_TYPE,
                HeaderValue::from_static(content_type(&target.input)),
            ),
            (WEBHOOK_ID, header_value(id)?),
            (WEBHOOK_TIMESTAMP, message.sent_at.as_seconds().into()),
            (
                WEBHOOK_SIGNATURE,
                header_value(&self.signer.sign(&message))?,
            ),
        ]);
        let request = OutgoingRequest {
            url: target.url.clone(),
            headers,
            body: target.input.clone(),
        };
        classify(self.client.send(request, slots).await?)
    }
}

#[async_trait]
impl Deliver for HttpDelivery {
    async fn deliver(&self, schedule: &Schedule, slots: HeldSlots) -> Result<(), DeliveryError> {
        let id = schedule.event_id();
        let headers = HeaderMap::from_iter([
            (IDEMPOTENCY_KEY, header_value(id.as_str())?),
            (SCHEDULE_NAME, header_value(schedule.name.as_str())?),
            (SCHEDULE_TIME, header_value(&schedule.time().to_string())?),
            (SCHEDULE_ATTEMPT, schedule.progress.attempts.into()),
        ]);
        let target = &schedule.request.target;
        self.send(&schedule.tenant, target, id.as_str(), headers, slots)
            .await
    }

    async fn tell(
        &self,
        tenant: &Name,
        message: &Target,
        id: &str,
        slots: HeldSlots,
    ) -> Result<(), DeliveryError> {
        let headers = HeaderMap::from_iter([(IDEMPOTENCY_KEY, header_value(id)?)]);
        self.send(tenant, message, id, headers, slots).await
    }
}

/// Names, IDs, times and signatures have no characters that a header cannot have.
fn header_value(text: &str) -> Result<HeaderValue, DeliveryError> {
    HeaderValue::try_from(text).map_err(|error| DeliveryError::Permanent(error.to_string()))
}

fn content_type(input: &str) -> &'static str {
    if serde_json::from_str::<IgnoredAny>(input).is_ok() {
        "application/json"
    } else {
        "text/plain; charset=utf-8"
    }
}

/// Decides whether the target has accepted an event, and if not, whether
/// another attempt could help.
fn classify(status: StatusCode) -> Result<(), DeliveryError> {
    if status.is_success() {
        return Ok(());
    }
    let message = format!("the target answered with status {}", status.as_u16());
    let temporary = status.is_server_error()
        || matches!(
            status,
            StatusCode::REQUEST_TIMEOUT
                | StatusCode::CONFLICT
                | StatusCode::TOO_EARLY
                | StatusCode::TOO_MANY_REQUESTS
        );
    Err(if temporary {
        DeliveryError::Temporary(message)
    } else {
        DeliveryError::Permanent(message)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn statuses_decide_whether_to_retry() {
        let is_temporary = |status: u16| {
            let status = StatusCode::from_u16(status).unwrap();
            matches!(classify(status), Err(DeliveryError::Temporary(_)))
        };
        for status in [408, 409, 425, 429, 500, 502, 503, 504] {
            assert!(is_temporary(status), "{status}");
        }
        for status in [301, 400, 401, 403, 404, 410, 422] {
            assert!(!is_temporary(status), "{status}");
        }
        assert_eq!(classify(StatusCode::ACCEPTED), Ok(()));
    }

    #[test]
    fn the_content_type_depends_on_the_input() {
        assert_eq!(content_type(r#"{"a":1}"#), "application/json");
        assert_eq!(content_type("hello"), "text/plain; charset=utf-8");
    }
}
