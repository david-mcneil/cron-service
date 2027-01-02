//! Tells tenants when events fail or runs are missed.
//!
//! A tenant gives one URL for all of its schedules. Without one it gets no messages,
//! and can still list its failures.

mod settings;

pub use settings::{MessageSettingError, MessageSettings};
