//! The rules of the service: what a schedule is, when it runs and what can
//! happen to it.
//!
//! Nothing here does I/O, reads a clock or picks a random number. Those come in
//! as arguments, so every rule can be tested by calling a function.

// A new state or kind of item needs a decision wherever they are told apart.
#![warn(clippy::wildcard_enum_match_arm)]

mod api_key;
mod client_token;
mod cron;
mod failure;
mod hex;
mod host;
mod id;
mod message_setting;
mod name;
mod page;
mod recurrence;
mod registered_target;
mod retry;
mod schedule;
mod target_url;
mod time;
mod timing;
mod window;
mod zone;

pub use api_key::{ApiKey, KeyHash};
pub use client_token::ClientToken;
pub use failure::Failure;
pub use hex::parse_32_bytes;
pub use host::{Host, HostAccess, HostRule};
pub use id::{ClaimId, EventId, ScheduleId, ServerId};
pub use message_setting::{
    CheckOutcome, FailureReport, MessageProgress, MessageSetting, REMEMBERED_ABSENCE,
};
pub use name::Name;
pub use page::{ListPosition, Listed, SchedulePage};
pub use recurrence::{FirstRun, Recurrence, Rule};
pub use registered_target::{RegisteredTarget, Registration};
pub use retry::{MAX_AGE_SECONDS, MAX_RETRIES, RetryPolicy, retry_delay};
pub use schedule::{
    Claim, EndedRun, MAX_INPUT_BYTES, PastRun, Progress, Refusal, Request, RequestError, Schedule,
    State, Step, Target, Transition,
};
#[cfg(test)]
pub use schedule::{ReplacedRun, Run};
pub use target_url::{MAX_URL_LENGTH, host_and_port, parse_url};
pub use time::Timestamp;
pub use timing::{Timing, TimingError, WrittenTiming};
pub use window::{END_MARGIN, Window, WindowError};
pub use zone::Zone;
