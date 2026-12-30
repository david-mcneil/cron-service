//! The rules of the service: what a schedule is, when it runs and what can
//! happen to it.
//!
//! Nothing here does I/O, reads a clock or picks a random number. Those come in
//! as arguments, so every rule can be tested by calling a function.

mod api_key;
mod cron;
mod host;
mod id;
mod name;
mod page;
mod recurrence;
mod registered_target;
mod retry;
mod schedule;
mod time;
mod window;
mod zone;

pub use api_key::{ApiKey, KeyHash};
pub use host::{Host, HostAccess, HostRule};
pub use id::{ClaimId, EventId, ScheduleId, ServerId};
pub use name::Name;
pub use page::{ListPosition, Listed, SchedulePage};
pub use recurrence::{FirstRun, Recurrence, Rule};
pub use registered_target::{RegisteredTarget, Registration};
pub use retry::{RetryPolicy, retry_delay};
pub use schedule::{
    PastRun, Progress, Refusal, Request, Schedule, State, Target, Timing, Transition,
};
#[cfg(test)]
pub use schedule::{ReplacedRun, Run};
pub use time::Timestamp;
pub use window::{END_MARGIN, Window, WindowError};
pub use zone::Zone;
