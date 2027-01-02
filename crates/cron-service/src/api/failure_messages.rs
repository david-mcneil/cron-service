//! The routes with which a tenant says where it wants to be told of failures.
//!
//! This file only translates from and to HTTP. The work is done in
//! [`crate::failure_messages`].

use std::sync::Arc;

use axum::Json;
use axum::body::Bytes;
use axum::extract::rejection::BytesRejection;
use axum::extract::{Extension, State};
use axum::http::StatusCode;
use serde::{Deserialize, Serialize};

use super::error::ApiError;
use super::{Api, strict_json};
use crate::domain::{MessageSetting, Name, parse_url};

#[derive(Debug, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
pub struct SetFailureMessagesBody {
    url: String,
}

#[derive(Debug, Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "PascalCase")]
pub struct FailureMessagesBody {
    url: String,
    creation_time: String,
}

impl From<MessageSetting> for FailureMessagesBody {
    fn from(setting: MessageSetting) -> Self {
        Self {
            url: setting.url.into(),
            creation_time: setting.created_at.to_string(),
        }
    }
}

/// Sets the URL that a tenant's failure messages go to.
pub async fn set(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
    body: Result<Bytes, BytesRejection>,
) -> Result<Json<FailureMessagesBody>, ApiError> {
    let body: SetFailureMessagesBody = strict_json::read(body)?;
    let url = parse_url(&body.url)?;
    let setting = api.message_settings.set(&tenant, url).await?;
    Ok(Json(setting.into()))
}

/// Shows a tenant where its failure messages go.
pub async fn get(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
) -> Result<Json<FailureMessagesBody>, ApiError> {
    let setting = api.message_settings.get(&tenant).await?;
    Ok(Json(setting.into()))
}

/// Ends the messages.
pub async fn remove(
    State(api): State<Arc<Api>>,
    Extension(tenant): Extension<Name>,
) -> Result<StatusCode, ApiError> {
    api.message_settings.remove(&tenant).await?;
    Ok(StatusCode::NO_CONTENT)
}
