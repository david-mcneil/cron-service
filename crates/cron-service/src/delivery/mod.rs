//! Hands events to their targets.
//!
//! This module makes one attempt and reports how it went. Whether and when to
//! try again is decided by the dispatcher.

mod http;
mod policy;

use async_trait::async_trait;
use thiserror::Error;

use crate::domain::Schedule;

pub use http::{HttpTarget, IDEMPOTENCY_KEY, SCHEDULE_ATTEMPT, SCHEDULE_NAME};
pub use policy::TargetPolicy;

/// Something that can deliver events. Another kind of target, such as a queue,
/// is another implementation of this trait.
#[async_trait]
pub trait Deliver: Send + Sync {
    async fn deliver(&self, schedule: &Schedule) -> Result<(), DeliveryError>;
}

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
