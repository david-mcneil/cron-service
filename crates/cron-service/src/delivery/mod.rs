//! Sends events to their targets, which are the URLs that tenants have chosen.
//!
//! This module makes one attempt and reports how it went. Whether and when to
//! try again is decided by the [`dispatcher`](crate::dispatcher).

#[cfg(feature = "server")]
mod http;
#[cfg(feature = "server")]
mod lookup;
mod policy;
mod request;

use std::sync::Arc;

use async_trait::async_trait;
use thiserror::Error;

use crate::domain::{Name, Schedule, Target};

#[cfg(feature = "server")]
pub use http::{HttpClient, Settings};
pub use policy::{AllowedAddresses, TargetNotAllowed, TargetPolicy};
#[cfg(any(test, feature = "try-it"))]
pub use request::OutgoingRequest;
pub use request::{HttpDelivery, SendRequest};
#[cfg(feature = "server")]
pub use request::{IDEMPOTENCY_KEY, SCHEDULE_ATTEMPT, SCHEDULE_NAME, SCHEDULE_TIME};

/// Something that can deliver events. Another kind of target, such as a queue,
/// is another implementation of this trait.
#[async_trait]
pub trait Deliver: Send + Sync {
    /// Makes one attempt to deliver the event that is due. The dispatcher
    /// decides whether another one follows.
    async fn deliver(&self, schedule: &Schedule, slots: HeldSlots) -> Result<(), DeliveryError>;

    /// Makes one attempt to tell a tenant of its failures. `message` is where that goes
    /// and what it says, and `id` identifies it to the receiver.
    async fn tell(
        &self,
        tenant: &Name,
        message: &Target,
        id: &str,
        slots: HeldSlots,
    ) -> Result<(), DeliveryError>;
}

/// The room that a delivery takes up in the limits of the server. It is free
/// again when every copy of this is gone.
///
/// A caller that has waited long enough drops the delivery. Work that goes on
/// even then has to keep a copy, or there would be no limit to it.
pub type HeldSlots = Arc<dyn Send + Sync>;

/// The messages are shown to the owner of the schedule. They say what went
/// wrong without revealing anything about this service's network.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum DeliveryError {
    /// A later attempt may work. The target may also have received the event,
    /// for example if only its answer was lost.
    #[error("{0}")]
    Temporary(String),
    /// The target understood the event and refused it.
    #[error("{0}")]
    Permanent(String),
}

impl DeliveryError {
    /// What a caller reports that has stopped waiting.
    pub fn no_answer() -> Self {
        Self::Temporary("the target did not answer in time".to_owned())
    }
}
