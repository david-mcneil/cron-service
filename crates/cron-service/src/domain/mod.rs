//! What a schedule is and how it changes.
//!
//! Nothing here does I/O, reads a clock or picks a random number. Those come
//! in as arguments, so every rule can be tested by calling a function.

mod api_key;
mod cron;
mod failed;
mod id;
mod name;
mod recurrence;
mod retry;
mod schedule;
mod time;
mod window;
mod zone;

pub use api_key::{ApiKey, KeyHash};
pub use failed::{FailedPage, FailedPosition};
pub use id::{ClaimId, EventId, ServerId};
pub use name::Name;
pub use recurrence::{FirstRun, Recurrence, Rule};
pub use retry::{RetryPolicy, retry_delay};
pub use schedule::{
    Event, PastRun, Progress, Refusal, Request, Run, Schedule, State, Target, Timing,
};
pub use time::Timestamp;
pub use window::{END_MARGIN, Window, WindowError};
pub use zone::Zone;
