//! The JSON with which a tenant learns of a failure, in a message and from the API.

use serde::Serialize;

use crate::domain::{Failure, FailureReport};

/// What one message says.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
pub struct MessageBody {
    failures: Vec<NamedFailureBody>,
    has_more: bool,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
struct NamedFailureBody {
    name: String,
    #[serde(flatten)]
    failure: FailureBody,
}

/// The latest failure of a schedule. It is the same in a message and in an answer of the
/// API.
#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
pub struct FailureBody {
    reason: FailureReason,
    schedule_time: String,
    attempts: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    missed_runs: Option<u32>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "UPPERCASE")]
enum FailureReason {
    /// The target did not accept the event.
    Failed,
    /// The event was never sent.
    Missed,
}

impl From<FailureReport> for MessageBody {
    fn from(report: FailureReport) -> Self {
        let failures = report.failures.into_iter();
        Self {
            failures: failures
                .map(|(name, failure)| NamedFailureBody {
                    name: name.into(),
                    failure: failure.into(),
                })
                .collect(),
            has_more: report.has_more,
        }
    }
}

impl From<Failure> for FailureBody {
    fn from(failure: Failure) -> Self {
        Self {
            reason: if failure.is_missed() {
                FailureReason::Missed
            } else {
                FailureReason::Failed
            },
            schedule_time: failure.time.to_string(),
            attempts: failure.attempts,
            last_error: failure.error,
            missed_runs: (failure.missed_runs > 0).then_some(failure.missed_runs),
        }
    }
}
