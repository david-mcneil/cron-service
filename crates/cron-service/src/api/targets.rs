//! The routes with which a tenant registers its targets, which are the URLs
//! that its events are sent to.
//!
//! This file only translates from and to HTTP. The work is done in
//! [`crate::targets`], which also says why targets have to be registered.

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::{BytesRejection, QueryRejection};
use axum::extract::{Extension, Query, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::error::ApiError;
use super::{Api, read_query, strict_json};
use crate::domain::{Name, RegisteredTarget, Registration, parse_url};

/// Sending a code makes a request to somebody who may not want it, so it uses up
/// more of the rate limit than other calls.
const REQUESTS_PER_CODE: usize = 10;

/// The call that returns a code, as [`confirm`] takes it. The message with the
/// code names it.
const CONFIRM_CALL: &str = "POST /targets/confirm";

#[derive(Debug, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct TargetUrl {
    url: String,
}

#[derive(Debug, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct ConfirmBody {
    url: String,
    code: String,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
pub struct TargetBody {
    url: String,
    state: TargetStateBody,
    creation_time: String,
    /// Until when the code can be returned.
    #[serde(skip_serializing_if = "Option::is_none")]
    expiration_time: Option<String>,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "UPPERCASE")]
enum TargetStateBody {
    Pending,
    Confirmed,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
pub struct TargetsBody {
    targets: Vec<TargetBody>,
}

impl From<RegisteredTarget> for TargetBody {
    fn from(target: RegisteredTarget) -> Self {
        let (state, expires_at) = match target.state {
            Registration::Pending { expires_at, .. } => {
                (TargetStateBody::Pending, Some(expires_at))
            }
            Registration::Confirmed => (TargetStateBody::Confirmed, None),
        };
        Self {
            url: target.url.into(),
            state,
            creation_time: target.created_at.to_string(),
            expiration_time: expires_at.map(|time| time.to_string()),
        }
    }
}

type Body = Result<Bytes, BytesRejection>;

/// Has a code sent to a URL, so that a tenant can show that it can read what
/// arrives there.
pub async fn register(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    body: Body,
) -> Result<Json<TargetBody>, ApiError> {
    // It has been counted as one request already.
    let more = REQUESTS_PER_CODE - 1;
    api.rate_limits.charge(&tenant, more, Instant::now());
    let body: TargetUrl = strict_json::read(body)?;
    let url = parse_url(&body.url)?;
    let target = api.targets.register(&tenant, url, CONFIRM_CALL).await?;
    Ok(Json(target.into()))
}

/// Takes the code back. From then on, events of the tenant can go to the
/// target.
pub async fn confirm(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    body: Body,
) -> Result<Json<TargetBody>, ApiError> {
    let body: ConfirmBody = strict_json::read(body)?;
    let url = parse_url(&body.url)?;
    let target = api.targets.confirm(&tenant, url, &body.code).await?;
    Ok(Json(target.into()))
}

/// Shows a tenant its targets, both confirmed ones and those that wait for
/// their code.
pub async fn list(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
) -> Result<Json<TargetsBody>, ApiError> {
    let targets = api.targets.list(&tenant).await?;
    let mut targets: Vec<_> = targets.into_iter().map(TargetBody::from).collect();
    targets.sort_by(|a, b| a.url.cmp(&b.url));
    Ok(Json(TargetsBody { targets }))
}

/// Takes a target away from a tenant. Schedules that use it go on.
pub async fn remove(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    query: Result<Query<TargetUrl>, QueryRejection>,
) -> Result<StatusCode, ApiError> {
    let url = parse_url(&read_query(query)?.url)?;
    api.targets.remove(&tenant, url).await?;
    Ok(StatusCode::NO_CONTENT)
}
