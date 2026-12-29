//! What a schedule is and how it changes.
//!
//! Nothing here does I/O, reads a clock or picks a random number. Those come
//! in as arguments, so every rule can be tested by calling a function.

mod failed;
mod id;
mod name;
mod retry;
mod schedule;
mod time;
mod window;

pub use failed::{FailedPage, FailedPosition};
pub use id::{ClaimId, EventId, WorkerId};
pub use name::Name;
pub use retry::{RetryPolicy, retry_delay};
pub use schedule::{Event, Progress, Refusal, Request, Schedule, State, Target};
pub use time::Timestamp;
pub use window::{END_MARGIN, Window, WindowError};
