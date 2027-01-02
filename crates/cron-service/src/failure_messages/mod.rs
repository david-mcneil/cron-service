//! Tells tenants when events fail or runs are missed.
//!
//! A tenant gives one URL for all of its schedules. Without one it gets no messages,
//! and can still list its failures.
//!
//! A message tells of everything that has failed since the last one, so a tenant with
//! thousands of failures at once gets one. The failures themselves are in the schedules.
//! What is stored here is only the URL, up to when the tenant has been told, and when a
//! server has to look again. The due index lists that moment like the time of an event,
//! so if a server disappears, another one looks.
//!
//! `settings` is what the API calls, and `sending` what the dispatcher calls.

mod body;
mod sending;
mod settings;

pub use body::FailureBody;
#[cfg(test)]
pub use body::MessageBody;
pub use sending::{Covered, FailureMessages};
pub use settings::{MessageSettingError, MessageSettings};
