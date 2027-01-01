//! What a caller gets when its call to the API fails.
//!
//! The modules below the API have error types of their own, which say what went
//! wrong and know nothing of HTTP. This file turns each of them into a status
//! code, a reason for programs and a message for people. The same problem
//! therefore gets the same answer on every route, and details that are only for
//! operators go to the log and not to the caller.

use axum::Json;
use axum::http::header::{RETRY_AFTER, WWW_AUTHENTICATE};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use crate::domain::{
    MAX_AGE_SECONDS, MAX_INPUT_BYTES, MAX_RETRIES, Refusal, RequestError, TimingError, WindowError,
};
use crate::service::ServiceError;
use crate::storage::StorageError;
use crate::targets::{TargetError, TargetProblem};

/// How much of a message a caller gets, in characters. Some messages repeat a part
/// of the request. Without this, the answer could be three times as long as the
/// request.
const MAX_MESSAGE: usize = 500;

/// Everything the API can answer besides success. The codes follow
/// EventBridge Scheduler where it has one for the case.
#[derive(Debug)]
pub enum ApiError {
    /// The request itself is wrong, whenever it is sent.
    Validation(String),
    /// The request has the right form, but cannot be carried out.
    Refused(Reason, String),
    TooLarge,
    Unauthorized,
    NotFound(String),
    NoSuchRoute,
    MethodNotAllowed,
    Conflict(Reason, String),
    RateLimited,
    /// The tenant has as many requests in progress as it may.
    TooManyAtOnce,
    /// It takes up to about a minute until another code can be sent.
    TooManyCodes(String),
    Overloaded,
    /// The request may or may not have taken effect.
    Unavailable,
    /// The detail is logged and not sent.
    Internal(String),
}

/// What went wrong, for programs. There is one for each case in which a client
/// would do something else, which is finer than the codes of EventBridge
/// Scheduler. Clients depend on the names, so a name and its meaning stay.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Reason {
    InvalidRequest,
    TimeHasPassed,
    TargetNotAllowed,
    TargetNotRegistered,
    TargetDidNotAccept,
    WrongCode,
    TooManyTargets,
    TooManySchedules,
    InvalidApiKey,
    NotFound,
    NameTaken,
    TokenReused,
    DeliveryInProgress,
    ScheduleFinished,
    KeyOfOtherTenant,
    TooManyRequests,
    ServerBusy,
    OutcomeUnknown,
    InternalError,
}

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct ErrorBody {
    code: &'static str,
    reason: Reason,
    message: String,
}

impl From<ServiceError> for ApiError {
    fn from(error: ServiceError) -> Self {
        match &error {
            ServiceError::Request(error) => (*error).into(),
            ServiceError::Window(WindowError::Closed) => {
                Self::Refused(Reason::TimeHasPassed, error.to_string())
            }
            ServiceError::Window(_) => Self::Validation(error.to_string()),
            ServiceError::Target(problem) => problem.clone().into(),
            ServiceError::TooManySchedules | ServiceError::TooManyStored => {
                Self::Refused(Reason::TooManySchedules, error.to_string())
            }
            ServiceError::NotFound => Self::NotFound(error.to_string()),
            ServiceError::NameTaken => Self::Conflict(Reason::NameTaken, error.to_string()),
            ServiceError::TokenReused => Self::Conflict(Reason::TokenReused, error.to_string()),
            ServiceError::CannotCancel(refusal) | ServiceError::CannotUpdate(refusal) => {
                match refusal {
                    Refusal::DeliveryInProgress => {
                        Self::Conflict(Reason::DeliveryInProgress, error.to_string())
                    }
                    Refusal::Finished => {
                        Self::Conflict(Reason::ScheduleFinished, error.to_string())
                    }
                    // Only attempts are refused for these, and no call makes one.
                    Refusal::NotDue | Refusal::NotDelivering => Self::Internal(error.to_string()),
                }
            }
            ServiceError::Unavailable(cause) => {
                tracing::warn!(error = %cause, "the store did not complete an operation");
                Self::Unavailable
            }
            ServiceError::Internal(cause) => Self::Internal(cause.to_string()),
        }
    }
}

impl From<TimingError> for ApiError {
    fn from(error: TimingError) -> Self {
        let field = match error {
            TimingError::Expression(_) => "ScheduleExpression",
            TimingError::DatesOfOneEvent | TimingError::Date => "StartDate and EndDate",
            TimingError::Window(_) => "FlexibleTimeWindow",
        };
        Self::Validation(format!("{field}: {error}"))
    }
}

/// The messages name the field of the JSON that has to change.
impl From<RequestError> for ApiError {
    fn from(error: RequestError) -> Self {
        Self::Validation(match error {
            // As for a URL that is registered.
            RequestError::UrlTooLong => {
                return Self::Refused(Reason::TargetNotAllowed, error.to_string());
            }
            RequestError::UrlNeedsRepair => {
                "Url must not contain spaces, control characters or backslashes".to_owned()
            }
            RequestError::UrlInvalid => "Url is not a valid URL".to_owned(),
            RequestError::InputTooLong => {
                format!("Target.Input is longer than {MAX_INPUT_BYTES} bytes")
            }
            RequestError::TooManyRetries => {
                format!("MaximumRetryAttempts must be at most {MAX_RETRIES}")
            }
            RequestError::AgeOutOfRange => format!(
                "MaximumEventAgeInSeconds must be between {} and {}",
                MAX_AGE_SECONDS.start(),
                MAX_AGE_SECONDS.end()
            ),
        })
    }
}

impl From<TargetProblem> for ApiError {
    fn from(problem: TargetProblem) -> Self {
        match problem {
            TargetProblem::NotAllowed(error) => {
                Self::Refused(Reason::TargetNotAllowed, error.to_string())
            }
            TargetProblem::NotRegistered => Self::Refused(
                Reason::TargetNotRegistered,
                format!(
                    "{problem}; register its URL or one above it with POST /targets, and confirm \
                     it with the code that is sent there"
                ),
            ),
        }
    }
}

impl From<TargetError> for ApiError {
    fn from(error: TargetError) -> Self {
        match error {
            TargetError::NotAllowed(error) => TargetProblem::from(error).into(),
            TargetError::NotAccepted(_) => {
                Self::Refused(Reason::TargetDidNotAccept, error.to_string())
            }
            TargetError::TooMany => Self::Refused(Reason::TooManyTargets, error.to_string()),
            TargetError::WrongCode => Self::Refused(
                Reason::WrongCode,
                format!("{error}; POST /targets sends a new one"),
            ),
            TargetError::TenantBusy => Self::TooManyAtOnce,
            TargetError::ServerBusy => Self::Overloaded,
            TargetError::HostBusy | TargetError::TooManyCodes => {
                Self::TooManyCodes(error.to_string())
            }
            TargetError::Storage(error) => error.into(),
        }
    }
}

impl From<StorageError> for ApiError {
    fn from(error: StorageError) -> Self {
        ServiceError::from(error).into()
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let retry_after = match &self {
            Self::TooManyCodes(_) => "60",
            _ => "1",
        };
        let (status, code, reason, message) = match self {
            Self::Validation(message) => (
                StatusCode::BAD_REQUEST,
                "ValidationException",
                Reason::InvalidRequest,
                message,
            ),
            Self::Refused(reason, message) => (
                StatusCode::BAD_REQUEST,
                "ValidationException",
                reason,
                message,
            ),
            Self::TooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "ValidationException",
                Reason::InvalidRequest,
                "the request body is too large".to_owned(),
            ),
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "UnauthorizedException",
                Reason::InvalidApiKey,
                "send a valid API key as \"Authorization: Bearer <key>\"".to_owned(),
            ),
            Self::NotFound(message) => (
                StatusCode::NOT_FOUND,
                "ResourceNotFoundException",
                Reason::NotFound,
                message,
            ),
            // The reason tells a client with a wrong URL from one whose schedule
            // is gone.
            Self::NoSuchRoute => (
                StatusCode::NOT_FOUND,
                "ResourceNotFoundException",
                Reason::InvalidRequest,
                "there is nothing at this path".to_owned(),
            ),
            Self::MethodNotAllowed => (
                StatusCode::METHOD_NOT_ALLOWED,
                "ValidationException",
                Reason::InvalidRequest,
                "this path does not support the method".to_owned(),
            ),
            Self::Conflict(reason, message) => {
                (StatusCode::CONFLICT, "ConflictException", reason, message)
            }
            Self::RateLimited => (
                StatusCode::TOO_MANY_REQUESTS,
                "ThrottlingException",
                Reason::TooManyRequests,
                "the tenant's request rate is too high".to_owned(),
            ),
            Self::TooManyAtOnce => (
                StatusCode::TOO_MANY_REQUESTS,
                "ThrottlingException",
                Reason::TooManyRequests,
                "the tenant has too many requests in progress".to_owned(),
            ),
            Self::TooManyCodes(message) => (
                StatusCode::TOO_MANY_REQUESTS,
                "ThrottlingException",
                Reason::TooManyRequests,
                message,
            ),
            Self::Overloaded => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailableException",
                Reason::ServerBusy,
                "the server is busy; nothing was done".to_owned(),
            ),
            Self::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailableException",
                Reason::OutcomeUnknown,
                "the request may or may not have taken effect; repeat it, with the same \
                 ClientToken if it has one"
                    .to_owned(),
            ),
            Self::Internal(detail) => {
                tracing::error!(detail, "internal error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerException",
                    Reason::InternalError,
                    "internal error".to_owned(),
                )
            }
        };
        let body = ErrorBody {
            code,
            reason,
            message: shorten(message),
        };
        let mut response = (status, Json(body)).into_response();
        if matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        ) {
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static(retry_after));
        }
        if status == StatusCode::UNAUTHORIZED {
            // HTTP requires it, and the client of Java can fail without it.
            let scheme = HeaderValue::from_static("Bearer");
            response.headers_mut().insert(WWW_AUTHENTICATE, scheme);
        }
        response
    }
}

fn shorten(mut message: String) -> String {
    if let Some((end, _)) = message.char_indices().nth(MAX_MESSAGE) {
        message.truncate(end);
        message.push_str("...");
    }
    message
}

#[cfg(test)]
mod tests {
    use axum::body::to_bytes;
    use serde_json::Value;

    use super::*;
    use crate::delivery::{DeliveryError, TargetNotAllowed};

    #[tokio::test]
    async fn an_error_repeats_little_of_a_request() {
        for (message, expected) in [
            ("short".to_owned(), "short".to_owned()),
            ("ü".repeat(500), "ü".repeat(500)),
            ("ü".repeat(400_000), "ü".repeat(500) + "..."),
        ] {
            let answer = ApiError::Validation(message).into_response();
            let body = to_bytes(answer.into_body(), usize::MAX).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(body["Message"], expected);
        }
    }

    /// Clients depend on the status codes and on both names. Changing one here
    /// breaks them.
    #[tokio::test]
    async fn an_error_keeps_its_reason() {
        let (in_progress, finished) = (Refusal::DeliveryInProgress, Refusal::Finished);
        let not_accepted = TargetError::NotAccepted(DeliveryError::Temporary("503".to_owned()));
        let other_tenant = ApiError::Conflict(Reason::KeyOfOtherTenant, String::new());
        let cases: [(u16, &str, &str, Vec<ApiError>); 22] = [
            (
                400,
                "Validation",
                "INVALID_REQUEST",
                vec![
                    ApiError::Validation(String::new()),
                    RequestError::InputTooLong.into(),
                    RequestError::UrlNeedsRepair.into(),
                    RequestError::UrlInvalid.into(),
                    RequestError::TooManyRetries.into(),
                    RequestError::AgeOutOfRange.into(),
                    ServiceError::Window(WindowError::TooLong).into(),
                    ServiceError::Window(WindowError::TooFarAhead).into(),
                    ServiceError::Window(WindowError::NeverRuns).into(),
                ],
            ),
            (
                413,
                "Validation",
                "INVALID_REQUEST",
                vec![ApiError::TooLarge],
            ),
            (
                405,
                "Validation",
                "INVALID_REQUEST",
                vec![ApiError::MethodNotAllowed],
            ),
            (
                404,
                "ResourceNotFound",
                "INVALID_REQUEST",
                vec![ApiError::NoSuchRoute],
            ),
            (
                400,
                "Validation",
                "TIME_HAS_PASSED",
                vec![ServiceError::Window(WindowError::Closed).into()],
            ),
            (
                400,
                "Validation",
                "TARGET_NOT_ALLOWED",
                vec![
                    RequestError::UrlTooLong.into(),
                    TargetProblem::NotAllowed(TargetNotAllowed::Address).into(),
                    TargetError::NotAllowed(TargetNotAllowed::Address).into(),
                ],
            ),
            (
                400,
                "Validation",
                "TARGET_NOT_REGISTERED",
                vec![ServiceError::Target(TargetProblem::NotRegistered).into()],
            ),
            (
                400,
                "Validation",
                "TARGET_DID_NOT_ACCEPT",
                vec![not_accepted.into()],
            ),
            (
                400,
                "Validation",
                "WRONG_CODE",
                vec![TargetError::WrongCode.into()],
            ),
            (
                400,
                "Validation",
                "TOO_MANY_TARGETS",
                vec![TargetError::TooMany.into()],
            ),
            (
                400,
                "Validation",
                "TOO_MANY_SCHEDULES",
                vec![
                    ServiceError::TooManySchedules.into(),
                    ServiceError::TooManyStored.into(),
                ],
            ),
            (
                401,
                "Unauthorized",
                "INVALID_API_KEY",
                vec![ApiError::Unauthorized],
            ),
            (
                404,
                "ResourceNotFound",
                "NOT_FOUND",
                vec![ServiceError::NotFound.into()],
            ),
            (
                409,
                "Conflict",
                "NAME_TAKEN",
                vec![ServiceError::NameTaken.into()],
            ),
            (
                409,
                "Conflict",
                "TOKEN_REUSED",
                vec![ServiceError::TokenReused.into()],
            ),
            (
                409,
                "Conflict",
                "DELIVERY_IN_PROGRESS",
                vec![
                    ServiceError::CannotCancel(in_progress).into(),
                    ServiceError::CannotUpdate(in_progress).into(),
                ],
            ),
            (
                409,
                "Conflict",
                "SCHEDULE_FINISHED",
                vec![
                    ServiceError::CannotCancel(finished).into(),
                    ServiceError::CannotUpdate(finished).into(),
                ],
            ),
            (409, "Conflict", "KEY_OF_OTHER_TENANT", vec![other_tenant]),
            (
                429,
                "Throttling",
                "TOO_MANY_REQUESTS",
                vec![
                    ApiError::RateLimited,
                    TargetError::TenantBusy.into(),
                    TargetError::TooManyCodes.into(),
                    TargetError::HostBusy.into(),
                ],
            ),
            (
                503,
                "ServiceUnavailable",
                "SERVER_BUSY",
                vec![ApiError::Overloaded, TargetError::ServerBusy.into()],
            ),
            (
                503,
                "ServiceUnavailable",
                "OUTCOME_UNKNOWN",
                vec![StorageError::Conflict.into()],
            ),
            (
                500,
                "InternalServer",
                "INTERNAL_ERROR",
                vec![ApiError::Internal("a detail".to_owned())],
            ),
        ];
        for (status, code, reason, errors) in cases {
            for error in errors {
                let case = format!("{error:?}");
                let response = error.into_response();
                assert_eq!(response.status(), status, "{case}");
                let body = to_bytes(response.into_body(), 10_000).await.unwrap();
                let body: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(body["Code"], format!("{code}Exception"), "{case}");
                assert_eq!(body["Reason"], reason, "{case}");
                assert_ne!(body["Message"], "a detail");
            }
        }
    }
}
