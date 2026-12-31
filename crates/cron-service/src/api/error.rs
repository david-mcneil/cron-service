//! What a caller gets when its call to the API fails.
//!
//! The modules below the API have error types of their own, which say what went
//! wrong and know nothing of HTTP. This file turns each of them into a status
//! code and a message. The same problem therefore gets the same answer on every
//! route, and details that are only for operators go to the log and not to the
//! caller.

use axum::Json;
use axum::http::header::RETRY_AFTER;
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use crate::domain::{MAX_AGE_SECONDS, MAX_INPUT_BYTES, MAX_RETRIES, RequestError};
use crate::service::ServiceError;
use crate::storage::StorageError;
use crate::targets::{TargetError, TargetProblem};

/// Everything the API can answer besides success. The codes follow
/// EventBridge Scheduler where it has one for the case.
#[derive(Debug)]
pub enum ApiError {
    Validation(String),
    TooLarge,
    Unauthorized,
    NotFound(String),
    NoSuchRoute,
    MethodNotAllowed,
    Conflict(String),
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

#[derive(Serialize)]
#[serde(rename_all = "PascalCase")]
struct ErrorBody {
    code: &'static str,
    message: String,
}

impl From<ServiceError> for ApiError {
    fn from(error: ServiceError) -> Self {
        match &error {
            ServiceError::Request(error) => Self::Validation(describe(*error)),
            ServiceError::Window(_) => Self::Validation(error.to_string()),
            ServiceError::Target(problem) => problem.clone().into(),
            ServiceError::NotFound => Self::NotFound(error.to_string()),
            ServiceError::NameTaken
            | ServiceError::TokenReused
            | ServiceError::CannotCancel(_)
            | ServiceError::CannotUpdate(_) => Self::Conflict(error.to_string()),
            ServiceError::Unavailable(cause) => {
                tracing::warn!(error = %cause, "the store did not complete an operation");
                Self::Unavailable
            }
            ServiceError::Internal(cause) => Self::Internal(cause.to_string()),
        }
    }
}

/// Names the field of the JSON that has to change.
fn describe(error: RequestError) -> String {
    match error {
        RequestError::InputTooLong => {
            format!("Target.Input is longer than {MAX_INPUT_BYTES} bytes")
        }
        RequestError::UrlTooLong => error.to_string(),
        RequestError::TooManyRetries => {
            format!("MaximumRetryAttempts must be at most {MAX_RETRIES}")
        }
        RequestError::AgeOutOfRange => format!(
            "MaximumEventAgeInSeconds must be between {} and {}",
            MAX_AGE_SECONDS.start(),
            MAX_AGE_SECONDS.end()
        ),
    }
}

impl From<TargetProblem> for ApiError {
    fn from(problem: TargetProblem) -> Self {
        let mut message = problem.to_string();
        if problem == TargetProblem::NotRegistered {
            message += "; register its URL or one above it with POST /targets, and confirm it \
                        with the code that is sent there";
        }
        Self::Validation(message)
    }
}

impl From<TargetError> for ApiError {
    fn from(error: TargetError) -> Self {
        match error {
            TargetError::NotAllowed(_) | TargetError::NotAccepted(_) | TargetError::TooMany => {
                Self::Validation(error.to_string())
            }
            TargetError::WrongCode => {
                Self::Validation(format!("{error}; POST /targets sends a new one"))
            }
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
        let (status, code, message) = match self {
            Self::Validation(message) => (StatusCode::BAD_REQUEST, "ValidationException", message),
            Self::TooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "ValidationException",
                "the request body is too large".to_owned(),
            ),
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "UnauthorizedException",
                "send a valid API key as \"Authorization: Bearer <key>\"".to_owned(),
            ),
            Self::NotFound(message) => {
                (StatusCode::NOT_FOUND, "ResourceNotFoundException", message)
            }
            Self::NoSuchRoute => (
                StatusCode::NOT_FOUND,
                "ResourceNotFoundException",
                "there is nothing at this path".to_owned(),
            ),
            Self::MethodNotAllowed => (
                StatusCode::METHOD_NOT_ALLOWED,
                "ValidationException",
                "this path does not support the method".to_owned(),
            ),
            Self::Conflict(message) => (StatusCode::CONFLICT, "ConflictException", message),
            Self::RateLimited => (
                StatusCode::TOO_MANY_REQUESTS,
                "ThrottlingException",
                "the tenant's request rate is too high".to_owned(),
            ),
            Self::TooManyAtOnce => (
                StatusCode::TOO_MANY_REQUESTS,
                "ThrottlingException",
                "the tenant has too many requests in progress".to_owned(),
            ),
            Self::TooManyCodes(message) => (
                StatusCode::TOO_MANY_REQUESTS,
                "ThrottlingException",
                message,
            ),
            Self::Overloaded => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailableException",
                "the server is busy; nothing was done".to_owned(),
            ),
            Self::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "ServiceUnavailableException",
                "the request may or may not have taken effect; repeat it, with the same \
                 ClientToken if it has one"
                    .to_owned(),
            ),
            Self::Internal(detail) => {
                tracing::error!(detail, "internal error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "InternalServerException",
                    "internal error".to_owned(),
                )
            }
        };
        let mut response = (status, Json(ErrorBody { code, message })).into_response();
        if matches!(
            status,
            StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE
        ) {
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static(retry_after));
        }
        response
    }
}
